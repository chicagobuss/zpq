//! Known writer defects only. Unknown applications are modern; malformed known versions are 0.0.0.
//! This policy can decline bounds as limits, bounds as exact values, or null counts, but cannot make
//! otherwise unreadable bounds usable.
//! Sources and compatibility choices: docs/writer-statistics.md.

const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");

const spaces = " \t\r\n\x0b\x0c";

const App = enum {
    cpp,
    cpp_arrow,
    mr,
    zpq,
    parquet_go,
    segment_parquet_go,
    parquet_net,
    polars_bare,
    polars_python,
    polars_rust,
    arrow2,
    duckdb_bare,
};

const Writer = struct { app: App, version: Version };

const Version = struct {
    number: [3]u31 = .{ 0, 0, 0 },
    unknown: bool = false,
    pre: ?[]const u8 = null,

    fn numericOrder(v: Version, other: [3]u31) std.math.Order {
        return std.mem.order(u31, &v.number, &other);
    }

    // parquet-mr SemanticVersion places its extra suffix (e.g. rc2) before any ordinary prerelease.
    fn order(v: Version, other: Version) std.math.Order {
        const n = v.numericOrder(other.number);
        if (n != .eq) return n;
        if (v.unknown != other.unknown) return if (v.unknown) .lt else .gt;
        const a: std.SemanticVersion = .{
            .major = v.number[0],
            .minor = v.number[1],
            .patch = v.number[2],
            .pre = v.pre,
        };
        const b: std.SemanticVersion = .{
            .major = other.number[0],
            .minor = other.number[1],
            .patch = other.number[2],
            .pre = other.pre,
        };
        return a.order(b);
    }
};

/// Which claims in a column's statistics can be believed. Retained as runtime provenance through
/// copy/recompression where source `created_by` may no longer be available; never written to a footer.
/// Unknown applications remain trusted.
pub const Policy = packed struct(u8) {
    /// Bounds as limits (pruning, ordering): `.trust` = any; `.equal_only` = only when min == max; `.none` = never.
    bounds: Bounds = .trust,
    /// Bounds as exact values present in the chunk (e.g. min()/max() answers).
    exact: bool = true,
    /// `null_count` (and `ColumnIndex.null_pages` / `null_counts`): `.zero_only` believes only 0.
    null_count: NullCount = .trust,
    _pad: u3 = 0,

    pub const Bounds = enum(u2) { trust, equal_only, none };
    pub const NullCount = enum(u2) { trust, zero_only, none };

    pub const trust: Policy = .{};
    pub const absent: Policy = .{ .bounds = .none, .exact = false, .null_count = .none };
    pub const equal_only: Policy = .{ .bounds = .equal_only, .exact = true, .null_count = .trust };
    pub const no_bounds: Policy = .{ .bounds = .none, .exact = false, .null_count = .trust };
    pub const no_null_count: Policy = .{ .bounds = .trust, .exact = true, .null_count = .none };
    pub const zero_null_only: Policy = .{ .bounds = .trust, .exact = true, .null_count = .zero_only };
    pub const no_null_or_exact: Policy = .{ .bounds = .trust, .exact = false, .null_count = .none };
    pub const inexact_bounds: Policy = .{ .bounds = .trust, .exact = false, .null_count = .trust };

    pub fn isTrust(p: Policy) bool {
        return p == trust;
    }

    pub fn isAbsent(p: Policy) bool {
        return p.bounds == .none and p.null_count == .none;
    }

    /// Whether copied page-header statistics or ColumnIndex entries must be checked or stripped.
    /// Inexact-only policies only clear `is_*_value_exact` in the footer and leave page bytes untouched.
    pub fn touchesPages(p: Policy) bool {
        return p.bounds != .trust or p.null_count != .trust;
    }

    /// Whether bounds (min, max) can be used as limits (pruning / ordering).
    pub fn acceptsBounds(p: Policy, min: ?[]const u8, max: ?[]const u8) bool {
        return switch (p.bounds) {
            .trust => true,
            .none => false,
            .equal_only => min != null and max != null and std.mem.eql(u8, min.?, max.?),
        };
    }

    /// Whether a written `null_count` can be believed under this policy.
    pub fn acceptsNullCount(p: Policy, nc: ?i64) bool {
        return switch (p.null_count) {
            .trust => true,
            .zero_only => nc != null and nc.? == 0,
            .none => false,
        };
    }

    /// Whether a whole statistics record (bounds, exactness and null_count together) can be kept unchanged.
    pub fn accepts(p: Policy, min: ?[]const u8, max: ?[]const u8) bool {
        return p.null_count == .trust and p.exact and p.acceptsBounds(min, max);
    }

    pub fn combine(a: Policy, b: Policy) Policy {
        const bounds: Bounds = switch (a.bounds) {
            .none => .none,
            .equal_only => if (b.bounds == .none) .none else .equal_only,
            .trust => b.bounds,
        };
        const null_count: NullCount = switch (a.null_count) {
            .none => .none,
            .zero_only => if (b.null_count == .none) .none else .zero_only,
            .trust => b.null_count,
        };
        return .{
            .bounds = bounds,
            .exact = a.exact and b.exact and bounds != .none,
            .null_count = null_count,
        };
    }
};

/// Chunk- and file-level facts that narrow writer rules (footer format version, dictionary encoding,
/// and `original.created.by` from `key_value_metadata` when a copy tool kept provenance).
pub const Context = struct {
    footer_version: i32 = 0,
    dictionary: bool = false,
    original_created_by: ?[]const u8 = null,
};

pub fn isDictionary(cm: schema.ColumnMetaData) bool {
    if (cm.dictionary_page_offset != null) return true;
    for (cm.encodings.items) |enc| {
        if (enc == .RLE_DICTIONARY or enc == .PLAIN_DICTIONARY) return true;
    }
    return false;
}

pub fn chunkContext(cm: schema.ColumnMetaData, file_meta: ?*const schema.FileMetaData) Context {
    return .{
        .footer_version = if (file_meta) |fm| fm.version else 0,
        .dictionary = isDictionary(cm),
        .original_created_by = if (file_meta) |fm| fm.original_created_by else null,
    };
}

/// Extract `original.created.by` from raw `FileMetaData.key_value_metadata` (field 5, list header included).
/// Tools such as Java's `ParquetRewriter` stamp their own `created_by` while recording the source writer here.
pub fn originalCreatedBy(key_values: ?[]const u8) ?[]const u8 {
    const raw = key_values orelse return null;
    if (raw.len == 0) return null;
    var r = thrift.Reader.init(raw);
    const header = r.readByte() catch return null;
    if ((header & 0x0f) != @backingInt(thrift.Type.Struct)) return null;
    const count: usize = if (header >> 4 == 0xF) r.readVarInt(usize) catch return null else header >> 4;
    for (0..count) |_| {
        r.last_field_id = 0;
        r.readStructBegin();
        var key: ?[]const u8 = null;
        var val: ?[]const u8 = null;
        while (true) {
            const f = r.readFieldBegin() catch return null;
            if (f.type == .Stop) break;
            if (f.id == 1 and f.type == .Binary) {
                key = r.readString() catch return null;
            } else if (f.id == 2 and f.type == .Binary) {
                val = r.readString() catch return null;
            } else r.skip(f.type) catch return null;
        }
        if (key) |k| if (std.mem.eql(u8, k, "original.created.by")) return val;
    }
    return null;
}

const VersionCmp = enum { any, numeric, semver };
const When = enum { always, dictionary, v2_dictionary };
const ColumnKind = enum {
    any,
    non_signed_order,
    byte_array,
    bytes,
    byte_array_decimal,
    flba_decimal,
    bytes_decimal,
    string,
    timestamp,
    floats,
    uint32_or_uint64,
};

const Rule = struct {
    app: App,
    cmp: VersionCmp = .any,
    before: [3]u31 = .{ 0, 0, 0 },
    when: When = .always,
    columns: ColumnKind,
    policy: Policy,
};

const rules = [_]Rule{
    // Apache parquet-cpp: PARQUET-686/1025 unsigned order; PARQUET-1655 decimal bytes; ARROW-12513/11634 dict.
    .{ .app = .cpp, .cmp = .numeric, .before = .{ 1, 3, 0 }, .columns = .non_signed_order, .policy = .equal_only },
    .{ .app = .cpp, .columns = .bytes_decimal, .policy = .no_bounds },
    .{ .app = .cpp, .when = .dictionary, .columns = .byte_array, .policy = .no_null_or_exact },
    // Apache Arrow C++ (parquet-cpp-arrow < 6.0.0): ARROW-12513/11634 dict null_count=0 and full-dict bounds.
    .{
        .app = .cpp_arrow,
        .cmp = .semver,
        .before = .{ 6, 0, 0 },
        .when = .dictionary,
        .columns = .byte_array,
        .policy = .no_null_or_exact,
    },
    // Apache parquet-mr: PARQUET-251 binary corruption (conservative: ignores CDH); PARQUET-686/1025; PARQUET-1246 NaN.
    .{ .app = .mr, .cmp = .semver, .before = .{ 1, 8, 0 }, .columns = .bytes, .policy = .absent },
    .{ .app = .mr, .cmp = .numeric, .before = .{ 1, 10, 0 }, .columns = .non_signed_order, .policy = .equal_only },
    .{ .app = .mr, .cmp = .semver, .before = .{ 1, 10, 0 }, .columns = .floats, .policy = .no_bounds },
    // zpq < 0.6.0: BYTE_ARRAY DECIMAL bounds compared as unsigned bytes.
    .{ .app = .zpq, .cmp = .numeric, .before = .{ 0, 6, 0 }, .columns = .byte_array_decimal, .policy = .no_bounds },
    // xitongsys/parquet-go ("parquet-go version latest"): broken null_count, NaN bounds, shifted ColumnIndex.
    .{ .app = .parquet_go, .columns = .any, .policy = .absent },
    // Segment github.com/parquet-go/parquet-go < 0.28.0: NaN resets running float min/max.
    .{
        .app = .segment_parquet_go,
        .cmp = .semver,
        .before = .{ 0, 28, 0 },
        .columns = .floats,
        .policy = .no_bounds,
    },
    // Parquet.Net (through 6.1): UTF-16 string comparison; TIMESTAMP bounds always use ToUtc().ToUnixMilliseconds().
    .{ .app = .parquet_net, .columns = .string, .policy = .equal_only },
    .{ .app = .parquet_net, .columns = .timestamp, .policy = .no_bounds },
    // Polars bare "Polars" (0.19 .. 1.44.2 / 2.0.0-rc.1): FLBA decimal, floats/NaN, UInt32/64, dict nulls & exactness.
    // 1.38.1..1.44.2 wrote true_nulls * pages into dictionary chunks of any type (0 * pages stays 0).
    .{ .app = .polars_bare, .columns = .flba_decimal, .policy = .no_bounds },
    .{ .app = .polars_bare, .columns = .floats, .policy = .absent },
    .{ .app = .polars_bare, .columns = .uint32_or_uint64, .policy = .no_bounds },
    .{ .app = .polars_bare, .when = .dictionary, .columns = .any, .policy = .zero_null_only },
    .{ .app = .polars_bare, .when = .v2_dictionary, .columns = .bytes, .policy = .no_null_or_exact },
    .{ .app = .polars_bare, .when = .dictionary, .columns = .bytes, .policy = .inexact_bounds },
    // Polars versioned Python < 2.1.0 (PRs #29868, #30199) and standalone/cli < 0.56.0.
    .{ .app = .polars_python, .cmp = .semver, .before = .{ 2, 1, 0 }, .columns = .floats, .policy = .absent },
    .{
        .app = .polars_python,
        .cmp = .semver,
        .before = .{ 2, 1, 0 },
        .columns = .uint32_or_uint64,
        .policy = .no_bounds,
    },
    .{ .app = .polars_rust, .cmp = .semver, .before = .{ 0, 56, 0 }, .columns = .floats, .policy = .absent },
    .{
        .app = .polars_rust,
        .cmp = .semver,
        .before = .{ 0, 56, 0 },
        .columns = .uint32_or_uint64,
        .policy = .no_bounds,
    },
    // Arrow2 ("Arrow2 - Native Rust implementation of Arrow", archived at 0.18.0).
    .{ .app = .arrow2, .columns = .flba_decimal, .policy = .no_bounds },
    .{ .app = .arrow2, .columns = .floats, .policy = .absent },
    .{ .app = .arrow2, .columns = .uint32_or_uint64, .policy = .no_bounds },
    .{ .app = .arrow2, .when = .dictionary, .columns = .bytes, .policy = .no_null_or_exact },
    // DuckDB bare "DuckDB" (0.4.0 .. 1.0.0; fault fixed in 0.10.x): null_count summed across row groups.
    .{ .app = .duckdb_bare, .columns = .any, .policy = .no_null_count },
};

fn ruleMatchesWriter(rule: Rule, writer: Writer) bool {
    if (rule.app != writer.app) return false;
    return switch (rule.cmp) {
        .any => true,
        .numeric => writer.version.numericOrder(rule.before) == .lt,
        .semver => writer.version.order(.{ .number = rule.before }) == .lt,
    };
}

fn matchesWhen(when: When, ctx: Context) bool {
    return switch (when) {
        .always => true,
        .dictionary => ctx.dictionary,
        .v2_dictionary => ctx.footer_version == 2 and ctx.dictionary,
    };
}

fn matchesColumn(kind: ColumnKind, physical: schema.Type, elem: ?schema.StoredElement) bool {
    return switch (kind) {
        .any => true,
        .non_signed_order => !signedOrder(physical, elem),
        .byte_array => physical == .BYTE_ARRAY,
        .bytes => physical == .BYTE_ARRAY or physical == .FIXED_LEN_BYTE_ARRAY,
        .byte_array_decimal => physical == .BYTE_ARRAY and elem != null and isDecimal(elem.?.element),
        .flba_decimal => physical == .FIXED_LEN_BYTE_ARRAY and elem != null and isDecimal(elem.?.element),
        .bytes_decimal => (physical == .BYTE_ARRAY or physical == .FIXED_LEN_BYTE_ARRAY) and
            elem != null and isDecimal(elem.?.element),
        .string => blk: {
            if (physical != .BYTE_ARRAY) break :blk false;
            const e = (elem orelse break :blk false).element;
            break :blk (e.logical_type != null and (e.logical_type.? == .STRING or
                e.logical_type.? == .JSON or e.logical_type.? == .ENUM)) or
                e.converted_type == .UTF8 or e.converted_type == .JSON or e.converted_type == .ENUM;
        },
        .timestamp => blk: {
            if (physical != .INT64) break :blk false;
            const e = (elem orelse break :blk false).element;
            break :blk (e.logical_type != null and e.logical_type.? == .TIMESTAMP) or
                e.converted_type == .TIMESTAMP_MILLIS or e.converted_type == .TIMESTAMP_MICROS;
        },
        .floats => physical == .FLOAT or physical == .DOUBLE or
            (physical == .FIXED_LEN_BYTE_ARRAY and elem != null and schema.isFloat16(elem.?.element)),
        .uint32_or_uint64 => blk: {
            if (physical != .INT32 and physical != .INT64) break :blk false;
            const e = (elem orelse break :blk false).element;
            const width: i8 = if (physical == .INT32) 32 else 64;
            if (e.logical_type) |lt|
                break :blk lt == .INTEGER and !lt.INTEGER.isSigned and lt.INTEGER.bitWidth == width;
            break :blk e.converted_type == (if (physical == .INT32) schema.ConvertedType.UINT_32 else .UINT_64);
        },
    };
}

/// Whether any rule in the table can restrict a column of this writer. Used to skip leaf provenance walks on
/// modern writers without per-column probes.
pub fn mayRestrict(created_by: ?[]const u8) bool {
    const writer = parse(created_by) orelse return false;
    for (rules) |rule| if (ruleMatchesWriter(rule, writer)) return true;
    return false;
}

pub fn policy(
    created_by: ?[]const u8,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ctx: Context,
) Policy {
    var out = policyFor(created_by, physical, elem, ctx);
    if (ctx.original_created_by) |orig| if (!out.isAbsent()) {
        // Rewriters replace FileMetaData.version with their own, so check original_created_by with v2 rules too.
        const orig_ctx: Context = .{ .footer_version = 2, .dictionary = ctx.dictionary };
        out = out.combine(policyFor(orig, physical, elem, orig_ctx));
    };
    return out;
}

fn policyFor(
    created_by: ?[]const u8,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ctx: Context,
) Policy {
    const writer = parse(created_by) orelse return .trust;
    var out: Policy = .trust;
    for (rules) |rule| {
        if (!ruleMatchesWriter(rule, writer)) continue;
        if (!matchesWhen(rule.when, ctx)) continue;
        if (!matchesColumn(rule.columns, physical, elem)) continue;
        out = out.combine(rule.policy);
        if (out.isAbsent()) return .absent;
    }
    return out;
}

/// Whether a writer's whole statistics record is usable unchanged. `--trust-stats` cannot override a writer defect.
pub fn usable(
    created_by: ?[]const u8,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ctx: Context,
    min: ?[]const u8,
    max: ?[]const u8,
) bool {
    return policy(created_by, physical, elem, ctx).accepts(min, max);
}

/// Unversioned created_by strings whose full release history keeps repeated records whole in every indexed page:
/// Arrow2 (archived at 0.18.0; v0.11..0.18 + parquet2 v0.12..0.17) and Polars (forked from arrow2; #12604..#29106).
const whole_list_exact = [_][]const u8{
    "Arrow2 - Native Rust implementation of Arrow",
    "Polars",
};

/// Writers and first versions (or exact unversioned strings above) verified in upstream source to finish every
/// repeated record in its page when writing an OffsetIndex. Everything else is read as if unindexed.
const whole_list_writers = [_]struct { app: []const u8, since: Version }{
    .{ .app = "parquet-cpp-arrow", .since = .{ .number = .{ 12, 0, 0 } } },
    .{ .app = "parquet-mr", .since = .{ .number = .{ 1, 11, 0 } } },
    .{ .app = "parquet-rs", .since = .{ .number = .{ 41, 0, 0 } } },
    .{ .app = "parquet-go", .since = .{ .number = .{ 18, 8, 0 } } },
    .{ .app = "zpq", .since = .{ .number = .{ 0, 7, 2 } } },
    .{ .app = "Polars", .since = .{ .number = .{ 0, 0, 0 } } },
    .{ .app = "Polars (python)", .since = .{ .number = .{ 0, 0, 0 } } },
    .{ .app = "Polars (standalone)", .since = .{ .number = .{ 0, 0, 0 } } },
    .{ .app = "Polars (cli)", .since = .{ .number = .{ 0, 0, 0 } } },
    // Hardwood 1.0.x had no writer; 1.1.0.Beta1 cut lists but wrote no OffsetIndex, and Beta2+ keep them whole.
    // Dot suffixes sort below 1.1.0, so 1.0.0 admits 1.1.0.Beta2+ and Final without trusting 0.x.
    .{ .app = "hardwood", .since = .{ .number = .{ 1, 0, 0 } } },
};

/// Whether a list column's OffsetIndex can be trusted to start every page at a row boundary.
pub fn keepsListsWhole(created_by: ?[]const u8) bool {
    const text = std.mem.trim(u8, created_by orelse return false, spaces);
    for (whole_list_exact) |exact| {
        if (std.mem.eql(u8, text, exact)) return true;
    }
    const w = parseVersioned(text) orelse return false;
    for (whole_list_writers) |entry| {
        if (std.mem.eql(u8, w.app, entry.app)) return w.version.order(entry.since) != .lt;
    }
    return false;
}

fn parseVersioned(text: []const u8) ?struct { app: []const u8, version: Version } {
    var words = std.mem.tokenizeAny(u8, text, spaces);
    const first = words.next() orelse return null;
    var app_end = first.len;
    while (words.next()) |tok| {
        if (!std.mem.eql(u8, tok, "version")) {
            app_end = @intFromPtr(tok.ptr) - @intFromPtr(text.ptr) + tok.len;
            continue;
        }
        const version = parseVersion(words.next() orelse return null) orelse return null;
        const rest = std.mem.trim(u8, words.rest(), spaces);
        if (rest.len != 0) {
            if (rest.len < 2 or rest[0] != '(' or rest[rest.len - 1] != ')') return null;
            const inner = std.mem.trim(u8, rest[1 .. rest.len - 1], spaces);
            var build = std.mem.tokenizeAny(u8, inner, spaces);
            if (!std.mem.eql(u8, build.next() orelse return null, "build")) return null;
            if (std.mem.findAny(u8, build.rest(), "()") != null) return null;
        }
        return .{ .app = text[0..app_end], .version = version };
    }
    return null;
}

fn isDecimal(e: schema.SchemaElement) bool {
    return (e.logical_type != null and e.logical_type.? == .DECIMAL) or e.converted_type == .DECIMAL;
}

fn signedOrder(physical: schema.Type, elem: ?schema.StoredElement) bool {
    if (elem) |stored| {
        const e = stored.element;
        if (e.logical_type) |lt| return switch (lt) {
            .INTEGER => |it| it.isSigned,
            .DECIMAL, .DATE, .TIME, .TIMESTAMP, .FLOAT16 => true,
            else => false,
        };
        if (e.converted_type) |ct| return switch (ct) {
            .INT_8,
            .INT_16,
            .INT_32,
            .INT_64,
            .DATE,
            .TIME_MICROS,
            .TIME_MILLIS,
            .TIMESTAMP_MICROS,
            .TIMESTAMP_MILLIS,
            .DECIMAL,
            => true,
            else => false,
        };
    }
    return switch (physical) {
        .BOOLEAN, .INT32, .INT64, .FLOAT, .DOUBLE => true,
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT96 => false,
    };
}

/// Allocation-free, bounded by created_by length. Recognize exact application names, whitespace, optional build
/// wrappers, numeric Arrow versions (missing minor/patch = 0) and parquet-mr's rc/prerelease/build suffixes.
/// Known applications retain a 0.0.0 version unless parsing succeeds completely; unknown applications stay modern.
fn parse(created_by: ?[]const u8) ?Writer {
    const text = std.mem.trim(u8, created_by orelse return null, spaces);
    if (text.len == 0) return null;
    if (std.mem.eql(u8, text, "Arrow2 - Native Rust implementation of Arrow")) {
        return .{ .app = .arrow2, .version = .{} };
    }
    if (std.mem.eql(u8, text, "DuckDB")) return .{ .app = .duckdb_bare, .version = .{} };
    var words = std.mem.tokenizeAny(u8, text, spaces);
    const app = words.next() orelse return null;
    if (std.mem.eql(u8, app, "Polars")) {
        const next = words.next() orelse return .{ .app = .polars_bare, .version = .{} };
        if (std.mem.eql(u8, next, "version")) return parseTail(.polars_python, &words);
        const kind: App = if (std.mem.eql(u8, next, "(python)"))
            .polars_python
        else if (std.mem.eql(u8, next, "(standalone)") or std.mem.eql(u8, next, "(cli)"))
            .polars_rust
        else
            return null;
        return parseVersionKeyword(kind, &words);
    }
    const kind: App = kind: {
        if (std.mem.eql(u8, app, "parquet-mr")) break :kind .mr;
        if (std.mem.eql(u8, app, "parquet-cpp")) break :kind .cpp;
        if (std.mem.eql(u8, app, "parquet-cpp-arrow")) break :kind .cpp_arrow;
        if (std.mem.eql(u8, app, "zpq")) break :kind .zpq;
        if (std.mem.eql(u8, app, "parquet-go")) break :kind .parquet_go;
        if (std.mem.eql(u8, app, "github.com/parquet-go/parquet-go")) break :kind .segment_parquet_go;
        if (std.mem.eql(u8, app, "Parquet.Net")) break :kind .parquet_net;
        return null;
    };
    if (kind == .parquet_go) {
        // xitongsys/parquet-go hardcodes "parquet-go version latest"; leave arrow-go's numbered
        // "parquet-go version X.Y.Z" and fraugster's bare "parquet-go" unaffected.
        if (!std.mem.eql(u8, words.next() orelse return null, "version")) return null;
        if (!std.mem.eql(u8, words.next() orelse return null, "latest")) return null;
        if (!validBuild(std.mem.trim(u8, words.rest(), spaces))) return null;
        return .{ .app = .parquet_go, .version = .{} };
    }
    return parseVersionKeyword(kind, &words);
}

fn parseVersionKeyword(kind: App, words: *std.mem.TokenIterator(u8, .any)) Writer {
    const unknown: Writer = .{ .app = kind, .version = .{} };
    if (!std.mem.eql(u8, words.next() orelse return unknown, "version")) return unknown;
    return parseTail(kind, words);
}

fn parseTail(kind: App, words: *std.mem.TokenIterator(u8, .any)) Writer {
    const unknown: Writer = .{ .app = kind, .version = .{} };
    const tail = std.mem.trim(u8, words.rest(), spaces);
    if (tail.len == 0) return unknown;
    // Segment parquet-go omits the space before "(build )": "version 0.25.0(build )".
    const end = std.mem.findAny(u8, tail, spaces ++ "(") orelse tail.len;
    const version = parseVersion(tail[0..end]) orelse return unknown;
    if (!validBuild(std.mem.trim(u8, tail[end..], spaces))) return unknown;
    return .{ .app = kind, .version = version };
}

fn validBuild(rest: []const u8) bool {
    if (rest.len == 0) return true;
    if (rest.len < 2 or rest[0] != '(' or rest[rest.len - 1] != ')') return false;
    const inner = std.mem.trim(u8, rest[1 .. rest.len - 1], spaces);
    var build = std.mem.tokenizeAny(u8, inner, spaces);
    if (!std.mem.eql(u8, build.next() orelse return false, "build")) return false;
    return std.mem.findAny(u8, build.rest(), "()") == null;
}

fn parseVersion(text: []const u8) ?Version {
    var v: Version = .{};
    var at: usize = 0;
    for (&v.number, 0..) |*part, i| {
        const start = at;
        while (at < text.len and std.ascii.isDigit(text[at])) : (at += 1) {}
        if (at == start) return null;
        part.* = std.fmt.parseUnsigned(u31, text[start..at], 10) catch return null;
        if (at == text.len) return v;
        if (i != 2) {
            if (text[at] != '.') return null;
            at += 1;
        }
    }
    const unknown = at;
    while (at < text.len and text[at] != '-' and text[at] != '+') : (at += 1) {
        const c = text[at];
        if (!std.ascii.isAlphanumeric(c) and c != '.' and c != '_') return null;
    }
    v.unknown = at != unknown;
    if (at < text.len and text[at] == '-') {
        const start = at + 1;
        at = std.mem.findScalarPos(u8, text, start, '+') orelse text.len;
        const pre = text[start..at];
        if (!identifiers(pre, true)) return null;
        v.pre = pre;
    }
    if (at < text.len) {
        if (text[at] != '+' or !identifiers(text[at + 1 ..], false)) return null;
    }
    return v;
}

fn identifiers(text: []const u8, pre: bool) bool {
    var parts = std.mem.splitScalar(u8, text, '.');
    while (parts.next()) |id| {
        if (id.len == 0) return false;
        var digits = true;
        for (id) |c| {
            if (!std.ascii.isAlphanumeric(c) and c != '-') return false;
            digits = digits and std.ascii.isDigit(c);
        }
        // std.SemanticVersion.order parses numeric identifiers; validate their range before it can do so.
        if (pre and digits) _ = std.fmt.parseUnsigned(u31, id, 10) catch return false;
    }
    return true;
}

const testing = std.testing;

test "writer statistics: list OffsetIndex allowlist" {
    for ([_]?[]const u8{
        null,
        "",
        "hyparquet",
        "Arrow2",
        "Polars (python)",
        "Polars (python) version latest",
        "Polars (other) version 2.2.0",
        "Polars (python) version 2.2.0 trailing",
        "foo Polars version 2.2.0",
        "version 2.2.0",
        "parquet-cpp version 1.5.1",
        "parquet-cpp-arrow version 11.0.0",
        "parquet-mr version 1.10.0 (build abc)",
        "parquet-rs",
        "parquet-rs version 40.0.0",
        "parquet-rs version 41.0.0-alpha",
        "parquet-go version latest",
        "parquet-go version 18.7.0",
        "zpq version 0.7.0",
        "zpq version 0.7.1",
        "zpq version 0.7.2-dev",
        "hardwood",
        "hardwood version 0.9.0",
        "parquet-cpp-arrow version 24.0.0 trailing",
    }) |by| try testing.expect(!keepsListsWhole(by));
    for ([_][]const u8{
        "Arrow2 - Native Rust implementation of Arrow",
        "Polars",
        "Polars version 2.0.0",
        "Polars (python) version 2.2.0 (build 08b2814ce6386c0efe0fea512912353f42a8b7b6)",
        "Polars (standalone) version 0.55.2 (build <unknown>)",
        "Polars (cli) version 0.55.2 (build abc)",
        "Polars (python) version 2.0.0-rc.2 (build abc)",
        "parquet-cpp-arrow version 12.0.0",
        "parquet-cpp-arrow version 27.0.0",
        "parquet-mr version 1.11.0 (build abc)",
        "parquet-rs version 41.0.0",
        "parquet-rs version 41.0.0 (build abc)",
        "parquet-go version 18.8.0",
        "zpq version 0.7.2",
        "hardwood version 1.1.0.Final (build 75d0120)",
    }) |by| try testing.expect(keepsListsWhole(by));
    try testing.expectEqual(Policy.trust, policy("parquet-rs version 40.0.0", .BYTE_ARRAY, null, .{}));
    try testing.expectEqual(Policy.trust, policy("parquet-cpp-arrow version 24.0.0", .BYTE_ARRAY, null, .{}));
}

test "writer statistics: numeric boundaries equal extrema and conservative CDH rejection" {
    const Case = struct { writer: []const u8, signed: bool = true, bytes: bool, equal_bytes: bool };
    const spaced = " \tparquet-mr \n version \x0b 1.7.0rc99-SNAPSHOT \r ( build hash ) ";
    const cases = [_]Case{
        .{ .writer = "parquet-cpp version 1.2.9", .bytes = false, .equal_bytes = true },
        .{ .writer = "parquet-cpp version 1.3.0", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-cpp version 1.3.0-SNAPSHOT", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-cpp version 1.10.0", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-mr version 1.7.999", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.8.0-SNAPSHOT", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.8.0rc2-SNAPSHOT", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.8.0", .bytes = false, .equal_bytes = true },
        .{ .writer = "parquet-mr version 1.9.999", .bytes = false, .equal_bytes = true },
        .{ .writer = "parquet-mr version 1.10.0", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-mr version 1.10.0-SNAPSHOT", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-mr version 2.0.0", .bytes = true, .equal_bytes = true },
        .{ .writer = "parquet-mr version 1.5.0-cdh5.4.999", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0-cdh5.5.0", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0-cdh5.5.0-SNAPSHOT (build hash)", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0-cdh5.5.1+build", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0-cdh5.6.0", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0ab-cdh5.5.0+cd", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.0", .bytes = false, .equal_bytes = false },
        .{ .writer = "parquet-mr version 1.5.1-cdh5.5.0", .bytes = false, .equal_bytes = false },
        .{ .writer = spaced, .bytes = false, .equal_bytes = false },
    };
    for (cases) |c| {
        try testing.expectEqual(c.signed, usable(c.writer, .INT64, null, .{}, "a", "b"));
        for ([_]schema.Type{ .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY }) |t| {
            try testing.expectEqual(c.bytes, usable(c.writer, t, null, .{}, "a", "b"));
            try testing.expectEqual(c.equal_bytes, usable(c.writer, t, null, .{}, "a", "a"));
        }
        try testing.expectEqual(c.bytes, usable(c.writer, .BYTE_ARRAY, null, .{}, null, null));
    }
}

test "review: released zpq byte-array DECIMAL bounds cannot prune values" {
    const elem: schema.SchemaElement = .{
        .name = "d",
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .num_children = null,
        .converted_type = .DECIMAL,
        .scale = 0,
        .precision = 9,
        .field_id = null,
    };
    try testing.expectEqual(Policy.no_bounds, policy("zpq version 0.5.2", .BYTE_ARRAY, .{ .element = elem }, .{}));
    try testing.expectEqual(Policy.no_bounds, policy("zpq version broken", .BYTE_ARRAY, .{ .element = elem }, .{}));
    try testing.expectEqual(Policy.trust, policy("zpq version 0.6.0", .BYTE_ARRAY, .{ .element = elem }, .{}));
    try testing.expectEqual(
        Policy.trust,
        policy("zpq version 0.5.2", .FIXED_LEN_BYTE_ARRAY, .{ .element = elem }, .{}),
    );
}

test "writer statistics: mayRestrict gates leaf provenance walks from the rules table" {
    for ([_][]const u8{
        "zpq version 0.5.2",
        "zpq version broken",
        "parquet-mr version 1.9.0",
        "parquet-cpp version 1.5.1-SNAPSHOT",
        "parquet-cpp-arrow version 5.0.0",
        "parquet-cpp-arrow version broken",
        "parquet-go version latest",
        "github.com/parquet-go/parquet-go version 0.25.0(build )",
        "github.com/parquet-go/parquet-go version 0.27.0(build )",
        "github.com/parquet-go/parquet-go version broken",
        "Parquet.Net version 5.1.1 (build abc)",
        "Polars",
        "Polars (python) version 2.0.0 (build abc)",
        "Polars (python) version 2.1.0-rc.1 (build abc)",
        "Polars (standalone) version 0.55.1 (build abc)",
        "Polars (cli) version 0.55.2 (build abc)",
        "Arrow2 - Native Rust implementation of Arrow",
        "DuckDB",
    }) |by| try testing.expect(mayRestrict(by));

    for ([_]?[]const u8{
        null,
        "",
        "zpq version 0.6.0",
        "parquet-mr version 1.10.0",
        "parquet-cpp-arrow version 6.0.0",
        "parquet-cpp-arrow version 24.0.0",
        "parquet-go version 18.8.0",
        "parquet-go",
        "github.com/parquet-go/parquet-go version 0.28.0(build )",
        "github.com/parquet-go/parquet-go version 0.34.2(build )",
        "Polars (python) version 2.1.0 (build abc)",
        "Polars (python) version 2.2.0 (build <unknown>)",
        "Polars (standalone) version 0.56.0 (build abc)",
        "Polars (cli) version 0.56.0 (build abc)",
        "DuckDB version v1.1.0 (build abc)",
        "DuckDB version v2.0.0",
        "Spark version 4.0.0",
    }) |by| try testing.expect(!mayRestrict(by));
}

test "writer statistics: unknown applications stay modern and malformed known versions are distrusted" {
    const modern = [_]?[]const u8{
        null,
        "",
        "unknown",
        "parquet-mr-other version 1.0.0",
        "zpq version 0.6.0",
        "parquet-cpp-arrow version 6.0.0",
        "parquet-cpp-arrow version 24.0.0",
        "Arrow version 1.0.0",
        "DuckDB version v2.0.0",
        "Polars (python) version 2.1.0 (build abc)",
        "Spark version 4.0.0",
        "parquet-mr version 1.15.2 (build spark)",
    };
    for (modern) |s| for ([_]schema.Type{ .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT32, .DOUBLE }) |t| {
        try testing.expect(usable(s, t, null, .{ .footer_version = 2, .dictionary = true }, "a", "b"));
        try testing.expect(usable(s, t, null, .{}, null, null));
    };
    const known_malformed = [_][]const u8{
        "parquet-mr",
        "parquet-mr version",
        "parquet-mr version nope",
        "parquet-mr version 1.",
        "parquet-mr version 1.7.",
        "parquet-mr version 1.7.x",
        "parquet-mr version 2147483648.0.0",
        "parquet-mr version -1.7.0",
        "parquet-mr version 1.7.0-",
        "parquet-mr version 1.7.0+",
        "parquet-mr version 1.7.0+a+b",
        "parquet-mr version 1.7.0 garbage",
        "parquet-mr version 1.7.0 (build missing",
        "parquet-mr version 1.7.0-cdh5.5.999999999999999999999999",
        "parquet-mr version 1.7.0 (bad hash)",
        "parquet-mr version 1.7.0 (build hash) trailing",
    };
    for (known_malformed) |by| {
        try testing.expect(!usable(by, .BYTE_ARRAY, null, .{}, "a", "a"));
        try testing.expect(!usable(by, .FIXED_LEN_BYTE_ARRAY, null, .{}, "a", "b"));
        try testing.expect(usable(by, .INT32, null, .{}, "a", "b"));
    }
    for ([_][]const u8{ "parquet-cpp", "parquet-cpp version garbage", "parquet-cpp version 1.3.bad" }) |by| {
        try testing.expectEqual([3]u31{ 0, 0, 0 }, parse(by).?.version.number);
        try testing.expect(!usable(by, .BYTE_ARRAY, null, .{}, "a", "b"));
        try testing.expect(usable(by, .BYTE_ARRAY, null, .{}, "a", "a"));
        try testing.expect(usable(by, .INT32, null, .{}, "a", "b"));
    }
    for ([_][]const u8{ "parquet-mr version 1", "parquet-mr version 1.7", "parquet-cpp version 1.2" }) |s|
        try testing.expect(!usable(s, .BYTE_ARRAY, null, .{}, "a", "b"));
    try testing.expectEqual(
        Policy.absent,
        policy("Polars (python) version broken", .DOUBLE, null, .{}),
    );
    try testing.expectEqual(
        Policy.no_null_or_exact,
        policy("parquet-cpp-arrow version broken", .BYTE_ARRAY, null, .{ .dictionary = true }),
    );
}

test "writer statistics: signed logical order is distinct from the physical byte order" {
    var e = @import("test_fixtures.zig").statsLeaf(.INT32);
    e.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    const old = "parquet-cpp version 1.2.0";
    try testing.expect(!usable(old, .INT32, .{ .element = e }, .{}, "a", "b"));
    try testing.expect(usable(old, .INT32, .{ .element = e }, .{}, "a", "a"));
    e.logical_type = null;
    e.converted_type = .UINT_32;
    try testing.expect(!usable(old, .INT32, .{ .element = e }, .{}, "a", "b"));
    e.converted_type = .DATE;
    try testing.expect(usable(old, .INT32, .{ .element = e }, .{}, "a", "b"));
    e.type = .FIXED_LEN_BYTE_ARRAY;
    e.converted_type = .DECIMAL;
    // parquet-cpp (PARQUET-1655) declines FLBA/BYTE_ARRAY DECIMAL bounds across all versions;
    // parquet-mr 1.8.0 trusts them.
    try testing.expectEqual(Policy.no_bounds, policy(old, .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}));
    try testing.expect(!usable("parquet-mr version 1.7.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "a"));
    try testing.expect(usable("parquet-mr version 1.8.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "b"));
    e.logical_type = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } };
    try testing.expect(usable("parquet-mr version 1.8.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "b"));
}

test "writer statistics: xitongsys parquet-go version latest is absent while numbered arrow-go stays trusted" {
    for ([_]schema.Type{ .BOOLEAN, .INT32, .INT64, .FLOAT, .DOUBLE, .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY }) |t| {
        try testing.expectEqual(Policy.absent, policy("parquet-go version latest", t, null, .{}));
        try testing.expect(!usable("parquet-go version latest", t, null, .{}, "a", "a"));
        try testing.expectEqual(Policy.trust, policy("parquet-go version 18.7.0", t, null, .{}));
        try testing.expectEqual(Policy.trust, policy("parquet-go version 18.8.0 (build abc)", t, null, .{}));
        try testing.expectEqual(Policy.trust, policy("parquet-go", t, null, .{}));
        const seg_old = "github.com/parquet-go/parquet-go version 0.25.0(build )";
        const seg_new = "github.com/parquet-go/parquet-go version 0.28.0(build )";
        try testing.expectEqual(
            if (t == .FLOAT or t == .DOUBLE) Policy.no_bounds else Policy.trust,
            policy(seg_old, t, null, .{}),
        );
        try testing.expectEqual(Policy.trust, policy(seg_new, t, null, .{}));
    }
}

test "writer statistics: Parquet.Net TIMESTAMP loses bounds and STRING is equal_only while others stay trusted" {
    const w511 = "Parquet.Net version 5.1.1 (build 90fcfa5b5874057ec03a30bc42101ee74f5be8b7)";
    const w610 = "Parquet.Net version 6.1.0 (build c179d97bd2549b5f44a9241e729f869d4947ee59)";
    const statsLeaf = @import("test_fixtures.zig").statsLeaf;

    var ts_us = statsLeaf(.INT64);
    ts_us.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };
    var ts_ns = statsLeaf(.INT64);
    ts_ns.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .NANOS = .{} } } };
    var ts_us_ct = statsLeaf(.INT64);
    ts_us_ct.converted_type = .TIMESTAMP_MICROS;
    var ts_ms = statsLeaf(.INT64);
    ts_ms.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MILLIS = .{} } } };
    var ts_ms_ct = statsLeaf(.INT64);
    ts_ms_ct.converted_type = .TIMESTAMP_MILLIS;
    var time_us = statsLeaf(.INT64);
    time_us.logical_type = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };
    var str_col = statsLeaf(.BYTE_ARRAY);
    str_col.logical_type = .{ .STRING = .{} };
    const bin_col = statsLeaf(.BYTE_ARRAY);

    for ([_][]const u8{ w511, w610 }) |w| {
        try testing.expect(mayRestrict(w));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_us }, .{}));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ns }, .{}));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_us_ct }, .{}));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ms }, .{}));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ms_ct }, .{}));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = time_us }, .{}));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, .{}));
        try testing.expectEqual(Policy.equal_only, policy(w, .BYTE_ARRAY, .{ .element = str_col }, .{}));
        try testing.expect(!usable(w, .BYTE_ARRAY, .{ .element = str_col }, .{}, "a", "\xef\xbc\x80"));
        try testing.expect(usable(w, .BYTE_ARRAY, .{ .element = str_col }, .{}, "a", "a"));
        try testing.expectEqual(Policy.trust, policy(w, .BYTE_ARRAY, .{ .element = bin_col }, .{}));
        try testing.expectEqual(Policy.trust, policy(w, .INT32, .{ .element = statsLeaf(.INT32) }, .{}));
    }
}

test "writer statistics: Polars, Arrow2, PyArrow and bare DuckDB rules" {
    const statsLeaf = @import("test_fixtures.zig").statsLeaf;

    var dec_flba = statsLeaf(.FIXED_LEN_BYTE_ARRAY);
    dec_flba.type_length = 16;
    dec_flba.logical_type = .{ .DECIMAL = .{ .precision = 38, .scale = 6 } };
    var dec_i64 = statsLeaf(.INT64);
    dec_i64.logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 4 } };
    var f16_col = statsLeaf(.FIXED_LEN_BYTE_ARRAY);
    f16_col.type_length = 2;
    f16_col.logical_type = .{ .FLOAT16 = .{} };
    var u8_col = statsLeaf(.INT32);
    u8_col.logical_type = .{ .INTEGER = .{ .bitWidth = 8, .isSigned = false } };
    var u16_col = statsLeaf(.INT32);
    u16_col.logical_type = .{ .INTEGER = .{ .bitWidth = 16, .isSigned = false } };
    var u32_col = statsLeaf(.INT32);
    u32_col.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    var u64_col = statsLeaf(.INT64);
    u64_col.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    var str_col = statsLeaf(.BYTE_ARRAY);
    str_col.logical_type = .{ .STRING = .{} };

    const v1_plain: Context = .{ .footer_version = 1, .dictionary = false };
    const v1_dict: Context = .{ .footer_version = 1, .dictionary = true };
    const v2_plain: Context = .{ .footer_version = 2, .dictionary = false };
    const v2_dict: Context = .{ .footer_version = 2, .dictionary = true };

    // Bare "Polars": FLBA decimal, floats/f16, u32/u64, dict null_count zero_only (all types), v2 dict bytes none.
    try testing.expectEqual(
        Policy.no_bounds,
        policy("Polars", .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain),
    );
    try testing.expectEqual(Policy.trust, policy("Polars", .INT64, .{ .element = dec_i64 }, v1_plain));
    try testing.expectEqual(
        Policy.zero_null_only,
        policy("Polars", .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict),
    );
    try testing.expectEqual(Policy.absent, policy("Polars", .FLOAT, .{ .element = statsLeaf(.FLOAT) }, v1_plain));
    try testing.expectEqual(Policy.absent, policy("Polars", .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain));
    try testing.expectEqual(Policy.absent, policy("Polars", .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("Polars", .INT32, .{ .element = u32_col }, v1_plain));
    try testing.expectEqual(
        Policy.no_bounds.combine(.zero_null_only),
        policy("Polars", .INT32, .{ .element = u32_col }, v1_dict),
    );
    try testing.expectEqual(Policy.no_bounds, policy("Polars", .INT64, .{ .element = u64_col }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("Polars", .INT32, .{ .element = u8_col }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("Polars", .INT32, .{ .element = u16_col }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("Polars", .INT64, .{ .element = statsLeaf(.INT64) }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v2_plain));
    const v1_dict_str = policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v1_dict);
    try testing.expectEqual(Policy.inexact_bounds.combine(.zero_null_only), v1_dict_str);
    try testing.expect(v1_dict_str.acceptsNullCount(0));
    try testing.expect(!v1_dict_str.acceptsNullCount(1));
    try testing.expectEqual(Policy.no_null_or_exact, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v2_dict));

    // Versioned Polars: < 2.1.0 (python) and < 0.56.0 (standalone/cli) decline floats and u32/u64; >= trusted.
    const p200 = "Polars (python) version 2.0.0 (build 22a147de)";
    const p210_rc = "Polars (python) version 2.1.0-rc.1 (build abc)";
    const p210 = "Polars (python) version 2.1.0 (build abc)";
    const prust_old = "Polars (standalone) version 0.55.1 (build abc)";
    const pcli_old = "Polars (cli) version 0.55.2 (build <unknown>)";
    const prust_new = "Polars (standalone) version 0.56.0 (build abc)";
    for ([_][]const u8{ p200, p210_rc, prust_old, pcli_old }) |w| {
        try testing.expectEqual(Policy.absent, policy(w, .FLOAT, .{ .element = statsLeaf(.FLOAT) }, v1_plain));
        try testing.expectEqual(Policy.absent, policy(w, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain));
        try testing.expectEqual(Policy.absent, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT32, .{ .element = u32_col }, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = u64_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v2_dict));
    }
    for ([_][]const u8{ p210, prust_new }) |w| {
        try testing.expectEqual(Policy.trust, policy(w, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT32, .{ .element = u32_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = u64_col }, v1_plain));
    }

    // Arrow2: same faults regardless of footer version (v1 or v2).
    const a2 = "Arrow2 - Native Rust implementation of Arrow";
    try testing.expectEqual(Policy.no_bounds, policy(a2, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.absent, policy(a2, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy(a2, .INT32, .{ .element = u32_col }, v1_plain));
    try testing.expectEqual(Policy.no_null_or_exact, policy(a2, .BYTE_ARRAY, .{ .element = str_col }, v1_dict));
    try testing.expectEqual(Policy.trust, policy(a2, .BYTE_ARRAY, .{ .element = str_col }, v1_plain));

    // PyArrow (parquet-cpp <= 1.5.1-SNAPSHOT, parquet-cpp-arrow < 6.0.0).
    const pa3 = "parquet-cpp version 1.5.1-SNAPSHOT";
    const pa4 = "parquet-cpp-arrow version 4.0.0";
    const pa5 = "parquet-cpp-arrow version 5.0.0";
    const pa6 = "parquet-cpp-arrow version 6.0.0";
    try testing.expectEqual(Policy.no_bounds, policy(pa3, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy(pa3, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_dict));
    try testing.expectEqual(Policy.trust, policy(pa3, .INT64, .{ .element = dec_i64 }, v1_plain));
    try testing.expectEqual(Policy.trust, policy(pa4, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    for ([_][]const u8{ pa3, pa4, pa5 }) |w| {
        try testing.expectEqual(Policy.no_null_or_exact, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v1_dict));
        try testing.expectEqual(Policy.trust, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict));
    }
    try testing.expectEqual(Policy.trust, policy(pa6, .BYTE_ARRAY, .{ .element = str_col }, v1_dict));

    // Bare "DuckDB" declines null_count only; versioned DuckDB stays trusted.
    try testing.expectEqual(
        Policy.no_null_count,
        policy("DuckDB", .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain),
    );
    try testing.expectEqual(
        Policy.no_null_count,
        policy("DuckDB", .INT64, .{ .element = statsLeaf(.INT64) }, v1_plain),
    );
    try testing.expectEqual(Policy.trust, policy("DuckDB version v1.1.0 (build abc)", .DOUBLE, null, v1_plain));

    // parquet-mr < 1.10.0 declines FLOAT/DOUBLE bounds (PARQUET-1246 NaN max/min poison).
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.9.0", .FLOAT, null, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.9.0", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.10.0-SNAPSHOT", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.trust, policy("parquet-mr version 1.10.0", .FLOAT, null, v1_plain));
    try testing.expectEqual(Policy.trust, policy("parquet-mr version 1.10.0", .DOUBLE, null, v1_plain));

    // Segment github.com/parquet-go/parquet-go < 0.28.0 declines FLOAT/DOUBLE/FLOAT16 bounds.
    for ([_][]const u8{
        "github.com/parquet-go/parquet-go version 0.24.0(build )",
        "github.com/parquet-go/parquet-go version 0.27.0(build )",
        "github.com/parquet-go/parquet-go version 0.28.0-rc.1(build )",
        "github.com/parquet-go/parquet-go version 0.28.0(bad )",
    }) |w| {
        try testing.expectEqual(Policy.no_bounds, policy(w, .FLOAT, null, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .DOUBLE, null, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, null, v1_plain));
    }
    for ([_][]const u8{
        "github.com/parquet-go/parquet-go version 0.28.0(build )",
        "github.com/parquet-go/parquet-go version 0.28.0 (build abc)",
        "github.com/parquet-go/parquet-go version 0.34.2(build )",
    }) |w| {
        try testing.expectEqual(Policy.trust, policy(w, .DOUBLE, null, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
    }
}

test "writer statistics: original.created.by extraction and ParquetRewriter intersection" {
    const statsLeaf = @import("test_fixtures.zig").statsLeaf;
    var tw = thrift.Writer.init(testing.allocator);
    defer tw.deinit();
    // Three KeyValue entries: an entry with no value, an unrelated entry, and original.created.by.
    try tw.writeListBegin(.Struct, 3);
    tw.writeStructBegin();
    try tw.writeFieldString(1, "empty.key");
    try tw.writeStructEnd();
    tw.writeStructBegin();
    try tw.writeFieldString(1, "ARROW:schema");
    try tw.writeFieldString(2, "payload");
    try tw.writeStructEnd();
    tw.writeStructBegin();
    try tw.writeFieldString(1, "original.created.by");
    try tw.writeFieldString(2, "parquet-cpp version 1.5.1-SNAPSHOT");
    try tw.writeStructEnd();

    try testing.expectEqualStrings("parquet-cpp version 1.5.1-SNAPSHOT", originalCreatedBy(tw.bytes()).?);
    try testing.expectEqual(@as(?[]const u8, null), originalCreatedBy(null));
    try testing.expectEqual(@as(?[]const u8, null), originalCreatedBy(""));
    try testing.expectEqual(@as(?[]const u8, null), originalCreatedBy(&.{ 0x1c, 0xff }));

    var dec_flba = statsLeaf(.FIXED_LEN_BYTE_ARRAY);
    dec_flba.type_length = 8;
    dec_flba.logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 6 } };
    var str_col = statsLeaf(.BYTE_ARRAY);
    str_col.logical_type = .{ .STRING = .{} };
    const rewriter = "parquet-mr version 1.15.2 (build abc)";

    try testing.expectEqual(
        Policy.no_bounds,
        policy(rewriter, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, .{
            .footer_version = 1,
            .original_created_by = "parquet-cpp version 1.5.1-SNAPSHOT",
        }),
    );
    try testing.expectEqual(
        Policy.no_null_or_exact,
        policy(rewriter, .BYTE_ARRAY, .{ .element = str_col }, .{
            .footer_version = 1,
            .dictionary = true,
            .original_created_by = "parquet-cpp-arrow version 5.0.0",
        }),
    );
    try testing.expectEqual(
        Policy.no_null_count,
        policy(rewriter, .DOUBLE, null, .{ .footer_version = 1, .original_created_by = "DuckDB" }),
    );
    try testing.expectEqual(
        Policy.no_bounds,
        policy(rewriter, .DOUBLE, null, .{ .footer_version = 1, .original_created_by = "parquet-mr version 1.9.0" }),
    );
    // Rewritten Polars file has footer version 1, but original.created.by is evaluated conservatively as v2.
    try testing.expectEqual(
        Policy.no_null_or_exact,
        policy(rewriter, .BYTE_ARRAY, .{ .element = str_col }, .{
            .footer_version = 1,
            .dictionary = true,
            .original_created_by = "Polars",
        }),
    );
    try testing.expectEqual(
        Policy.trust,
        policy(rewriter, .DOUBLE, null, .{ .footer_version = 1, .original_created_by = "parquet-mr version 1.15.2" }),
    );
}
