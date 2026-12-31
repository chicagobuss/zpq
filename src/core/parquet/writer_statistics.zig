//! Writer-version statistics policy: proven, unknown, and defective writers.
//! By default, `null_count` and FLOAT/DOUBLE/FLOAT16 bounds are believed only from proven writers
//! (and list OffsetIndexes only from writers verified to keep repeated records whole). With
//! `Context.trust_unknown` (`--trust-stats`), unknown writers and `zpq` before 0.7.2 are believed
//! too; other known defects never are. Malformed versions of known writers match old-writer defect
//! rules and are never proven.
//! This policy only removes claims; it never makes otherwise unreadable bounds usable.
//! Sources and allowlist evidence: docs/writer-statistics.md.

const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");

const spaces = " \t\r\n\x0b\x0c";

const App = enum {
    cpp,
    cpp_arrow,
    mr,
    mr_trino,
    rs,
    datafusion,
    delta_rs,
    delta_rs_py,
    duckdb,
    duckdb_bare,
    polars_bare,
    polars_python,
    polars_rust,
    arrow2,
    fastparquet,
    clickhouse,
    arrow_go,
    xitongsys,
    segment_parquet_go,
    parquet_net,
    hardwood,
    hyparquet,
    dsnp_parquetjs,
    parquet_js,
    parquets,
    php_parquet,
    zpq,
};

const Writer = struct { app: App, version: ?Version };

/// Who wrote a file, read from its names once: reading them takes longer than the rules do, and those are asked for
/// every chunk. Borrows from the names.
pub const Known = struct {
    writer: ?Writer,
    original: ?Writer,

    pub fn of(created_by: ?[]const u8, original_created_by: ?[]const u8) Known {
        return .{ .writer = parse(created_by), .original = parse(original_created_by) };
    }
};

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
/// `original.created.by` from `key_value_metadata` when a copy tool kept provenance, and whether
/// unknown/unproven writers are believed under `--trust-stats` or defect-only checks).
pub const Context = struct {
    footer_version: i32 = 0,
    dictionary: bool = false,
    original_created_by: ?[]const u8 = null,
    trust_unknown: bool = false,
    /// What the file's names say, if somebody has read them.
    known: ?*const Known = null,
    /// True when `zpq inspect` probes known-defect rules: keeps `default_only` rules active.
    inspect: bool = false,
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
        .known = if (file_meta) |fm| if (fm.known_writers) |*known| known else null else null,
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
    flba_decimal,
    bytes_decimal,
    int32_decimal,
    string,
    timestamp,
    floats,
    uint32_or_uint64,
};

const Bound = struct {
    cmp: VersionCmp = .semver,
    since: [3]u31 = .{ 0, 0, 0 },

    fn matches(b: Bound, ver: ?Version) bool {
        return switch (b.cmp) {
            .any => true,
            .numeric => if (ver) |v| v.numericOrder(b.since) != .lt else false,
            .semver => if (ver) |v| v.order(.{ .number = b.since }) != .lt else false,
        };
    }
};

/// Proven floors per known writer: `null_count`, `FLOAT`/`DOUBLE`/`FLOAT16` bounds, and whole-list
/// `OffsetIndex` row boundaries. Unlisted or older writers are unknown (not proven) unless a defect rule
/// below also applies; unknown writers lose only `null_count` and float bounds by default.
const Spec = struct {
    null_count: ?Bound = null,
    float_bounds: ?Bound = null,
    lists_whole: ?Bound = null,
};

fn spec(app: App) Spec {
    return switch (app) {
        .zpq => .{
            .null_count = .{ .since = .{ 0, 7, 2 } },
            .float_bounds = .{ .since = .{ 0, 7, 2 } },
            .lists_whole = .{ .since = .{ 0, 7, 2 } },
        },
        .cpp_arrow => .{
            .null_count = .{ .since = .{ 6, 0, 0 } },
            .float_bounds = .{ .since = .{ 4, 0, 0 } },
            .lists_whole = .{ .since = .{ 12, 0, 0 } },
        },
        .cpp => .{
            .float_bounds = .{ .cmp = .numeric, .since = .{ 1, 3, 0 } },
        },
        .mr => .{
            .null_count = .{ .since = .{ 1, 0, 0 } },
            .float_bounds = .{ .since = .{ 1, 10, 0 } },
            .lists_whole = .{ .since = .{ 1, 11, 0 } },
        },
        .mr_trino => .{
            .null_count = .{ .since = .{ 484, 0, 0 } },
            .float_bounds = .{ .since = .{ 484, 0, 0 } },
        },
        .rs => .{
            .null_count = .{ .since = .{ 38, 0, 0 } },
            .float_bounds = .{ .since = .{ 38, 0, 0 } },
            .lists_whole = .{ .since = .{ 41, 0, 0 } },
        },
        .datafusion => .{
            .null_count = .{ .since = .{ 43, 0, 0 } },
            .float_bounds = .{ .since = .{ 43, 0, 0 } },
        },
        .delta_rs => .{
            .null_count = .{ .since = .{ 0, 32, 0 } },
            .float_bounds = .{ .since = .{ 0, 32, 0 } },
            .lists_whole = .{ .since = .{ 0, 32, 0 } },
        },
        .delta_rs_py => .{
            .null_count = .{ .since = .{ 1, 5, 1 } },
            .float_bounds = .{ .since = .{ 1, 5, 1 } },
            .lists_whole = .{ .since = .{ 1, 5, 1 } },
        },
        .duckdb => .{
            .null_count = .{ .since = .{ 1, 1, 0 } },
            .float_bounds = .{ .cmp = .numeric, .since = .{ 0, 0, 0 } },
        },
        .duckdb_bare => .{
            .float_bounds = .{ .cmp = .any },
        },
        .polars_python => .{
            .null_count = .{ .since = .{ 2, 1, 0 } },
            .float_bounds = .{ .since = .{ 2, 1, 0 } },
            .lists_whole = .{ .cmp = .numeric, .since = .{ 0, 0, 0 } },
        },
        .polars_rust => .{
            .null_count = .{ .since = .{ 0, 56, 0 } },
            .float_bounds = .{ .since = .{ 0, 56, 0 } },
            .lists_whole = .{ .cmp = .numeric, .since = .{ 0, 0, 0 } },
        },
        .polars_bare, .arrow2 => .{
            .lists_whole = .{ .cmp = .any },
        },
        .fastparquet => .{
            .null_count = .{ .since = .{ 0, 7, 2 } },
            .float_bounds = .{ .since = .{ 0, 7, 2 } },
        },
        .clickhouse => .{
            .null_count = .{ .cmp = .numeric, .since = .{ 24, 8, 0 } },
            .float_bounds = .{ .cmp = .numeric, .since = .{ 24, 8, 0 } },
        },
        .arrow_go => .{
            .null_count = .{ .since = .{ 18, 4, 0 } },
            .float_bounds = .{ .since = .{ 18, 4, 0 } },
            .lists_whole = .{ .since = .{ 18, 8, 0 } },
        },
        .segment_parquet_go => .{
            .null_count = .{ .since = .{ 0, 24, 0 } },
            .float_bounds = .{ .since = .{ 0, 28, 0 } },
        },
        .hardwood => .{
            // Hardwood 1.0.x had no writer; 1.1.0.Beta1 cut lists without writing an OffsetIndex, Beta2+ keep
            // them whole. `.Final` sorts as 1.1.0, so 1.1.0 admits 1.1.0.Final+ while rejecting Beta/CR/1.0.x.
            .null_count = .{ .since = .{ 1, 1, 0 } },
            .float_bounds = .{ .since = .{ 1, 1, 0 } },
            .lists_whole = .{ .since = .{ 1, 0, 0 } },
        },
        .xitongsys, .parquet_net, .hyparquet, .dsnp_parquetjs, .parquet_js, .parquets, .php_parquet => .{},
    };
}

const Rule = struct {
    app: App,
    cmp: VersionCmp = .any,
    before: [3]u31 = .{ 0, 0, 0 },
    when: When = .always,
    columns: ColumnKind,
    policy: Policy,
    /// When true, `--trust-stats` (`ctx.trust_unknown`, except under `inspect`) overrides this rule.
    default_only: bool = false,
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
    // zpq < 0.7.2: copies, merges and recompressions could carry any foreign writer's false stats under zpq's name
    // (including signed integers and dates from parquetjs / php-parquet), and < 0.6.0 wrote unsigned BYTE_ARRAY DECIMAL bounds.
    // Overridable with `--trust-stats` on read; still flagged by `zpq inspect` and stripped when 0.7.2 signs a copy.
    .{ .app = .zpq, .cmp = .semver, .before = .{ 0, 7, 2 }, .columns = .any, .policy = .absent, .default_only = true },
    // xitongsys/parquet-go ("parquet-go version latest"): broken null_count, NaN bounds, shifted ColumnIndex.
    .{ .app = .xitongsys, .columns = .any, .policy = .absent },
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
    // hyparquet (unversioned): <= 0.15.6 cut BYTE_ARRAY/FLBA max to 16 bytes without rounding up (slicing UTF-16
    // surrogate pairs); <= 0.16.8 ordered strings by UTF-16 and serialized INT32 DECIMAL stats as Float32.
    .{ .app = .hyparquet, .columns = .bytes, .policy = .no_bounds },
    .{ .app = .hyparquet, .columns = .int32_decimal, .policy = .no_bounds },
    // JS parquetjs family (unversioned): UTF-16 strings, JSON min==max==row[0], string-ordered INT64,
    // cumulative null_pages (@dsnp/parquetjs); @dobesv/parquets includes PLAIN's 4-byte length prefix.
    .{ .app = .dsnp_parquetjs, .columns = .any, .policy = .no_bounds },
    .{ .app = .parquet_js, .columns = .any, .policy = .no_bounds },
    .{ .app = .parquets, .columns = .any, .policy = .no_bounds },
    // codename/parquet and jocoon/parquet ("php-parquet", unversioned): ToUnixDays/ToUnixMilliseconds drop the
    // minus sign before 1970, NaN resets running min via PHP <=>, and ByteArrayDataTypeHandler::compare returns 0.
    .{ .app = .php_parquet, .columns = .any, .policy = .no_bounds },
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
    if (rule.cmp == .any) return true;
    const ver = writer.version orelse return true;
    return switch (rule.cmp) {
        .any => unreachable,
        .numeric => ver.numericOrder(rule.before) == .lt,
        .semver => ver.order(.{ .number = rule.before }) == .lt,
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
        .flba_decimal => physical == .FIXED_LEN_BYTE_ARRAY and elem != null and isDecimal(elem.?.element),
        .bytes_decimal => (physical == .BYTE_ARRAY or physical == .FIXED_LEN_BYTE_ARRAY) and
            elem != null and isDecimal(elem.?.element),
        .int32_decimal => physical == .INT32 and elem != null and isDecimal(elem.?.element),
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

/// Whether the policy can restrict any column of this writer by default. Used to skip leaf provenance walks on
/// proven writers without per-column probes. Unknown or absent `created_by` returns true.
pub fn mayRestrict(created_by: ?[]const u8) bool {
    const writer = parse(created_by) orelse return true;
    const sp = spec(writer.app);
    if (sp.null_count == null or !sp.null_count.?.matches(writer.version)) return true;
    if (sp.float_bounds == null or !sp.float_bounds.?.matches(writer.version)) return true;
    for (rules) |rule| if (ruleMatchesWriter(rule, writer)) return true;
    return false;
}

pub fn policy(
    created_by: ?[]const u8,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ctx: Context,
) Policy {
    var out = policyFor(if (ctx.known) |k| k.writer else parse(created_by), physical, elem, ctx);
    if (ctx.original_created_by) |orig| if (!out.isAbsent()) {
        // Rewriters replace FileMetaData.version with their own, so check original_created_by with v2 rules too.
        const orig_ctx: Context = .{
            .footer_version = 2,
            .dictionary = ctx.dictionary,
            .trust_unknown = ctx.trust_unknown,
            .inspect = ctx.inspect,
        };
        out = out.combine(policyFor(if (ctx.known) |k| k.original else parse(orig), physical, elem, orig_ctx));
    };
    return out;
}

fn policyFor(
    writer: ?Writer,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ctx: Context,
) Policy {
    var out: Policy = .trust;
    if (!ctx.trust_unknown) {
        const sp: Spec = if (writer) |w| spec(w.app) else .{};
        const ver = if (writer) |w| w.version else null;
        if (sp.null_count == null or !sp.null_count.?.matches(ver)) out = out.combine(.no_null_count);
        if (matchesColumn(.floats, physical, elem) and
            (sp.float_bounds == null or !sp.float_bounds.?.matches(ver)))
        {
            out = out.combine(.no_bounds);
        }
    }
    const w = writer orelse return out;
    for (rules) |rule| {
        if (rule.default_only and ctx.trust_unknown and !ctx.inspect) continue;
        if (!ruleMatchesWriter(rule, w)) continue;
        if (!matchesWhen(rule.when, ctx)) continue;
        if (!matchesColumn(rule.columns, physical, elem)) continue;
        out = out.combine(rule.policy);
        if (out.isAbsent()) return .absent;
    }
    return out;
}

/// Whether a writer's whole statistics record is usable unchanged. `--trust-stats` (`ctx.trust_unknown`) can
/// believe unknown writers and `zpq < 0.7.2`, never other known defects.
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

/// Whether a list column's OffsetIndex can be trusted to start every page at a row boundary.
pub fn keepsListsWhole(created_by: ?[]const u8) bool {
    const writer = parse(created_by) orelse return false;
    const bound = spec(writer.app).lists_whole orelse return false;
    return bound.matches(writer.version);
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

/// Allocation-free, bounded by created_by length. Recognizes exact application names, whitespace, optional build
/// wrappers, numeric Arrow versions (missing minor/patch = 0) and parquet-mr's rc/prerelease/build suffixes.
/// Known versioned applications with a missing or malformed version carry `version = null` (so defect rules apply
/// and proven floors do not); unlisted applications return null (unknown).
fn parse(created_by: ?[]const u8) ?Writer {
    const text = std.mem.trim(u8, created_by orelse return null, spaces);
    if (text.len == 0) return null;
    if (std.mem.eql(u8, text, "Arrow2 - Native Rust implementation of Arrow")) {
        return .{ .app = .arrow2, .version = null };
    }
    if (std.mem.eql(u8, text, "DuckDB")) return .{ .app = .duckdb_bare, .version = null };
    if (std.mem.eql(u8, text, "hyparquet")) return .{ .app = .hyparquet, .version = null };
    if (std.mem.eql(u8, text, "@dsnp/parquetjs")) return .{ .app = .dsnp_parquetjs, .version = null };
    if (std.mem.eql(u8, text, "parquet.js")) return .{ .app = .parquet_js, .version = null };
    if (std.mem.eql(u8, text, "parquets")) return .{ .app = .parquets, .version = null };
    if (std.mem.eql(u8, text, "php-parquet")) return .{ .app = .php_parquet, .version = null };
    var words = std.mem.tokenizeAny(u8, text, spaces);
    const app = words.next() orelse return null;
    if (std.mem.eql(u8, app, "Polars")) {
        const next = words.next() orelse return .{ .app = .polars_bare, .version = null };
        if (std.mem.eql(u8, next, "version")) {
            const w = parseTail(.polars_bare, &words, false);
            return if (w.version != null) w else null;
        }
        const kind: App = if (std.mem.eql(u8, next, "(python)"))
            .polars_python
        else if (std.mem.eql(u8, next, "(standalone)") or std.mem.eql(u8, next, "(cli)"))
            .polars_rust
        else
            return null;
        return parseVersionKeyword(kind, &words, false);
    }
    if (std.mem.eql(u8, app, "DuckDB")) {
        const next = words.next() orelse return null;
        if (!std.mem.eql(u8, next, "version")) return null;
        return parseTail(.duckdb, &words, true);
    }
    if (std.mem.eql(u8, app, "ClickHouse")) {
        const next = words.next() orelse return null;
        if (std.mem.eql(u8, next, "version")) return parseTail(.clickhouse, &words, true);
        if (next.len > 1 and next[0] == 'v') {
            const ver = parseVersion(next[1..]) orelse return null;
            return if (validBuild(std.mem.trim(u8, words.rest(), spaces)))
                .{ .app = .clickhouse, .version = ver }
            else
                null;
        }
        return null;
    }
    if (std.mem.eql(u8, app, "parquet-mr")) {
        const next = words.next() orelse return .{ .app = .mr, .version = null };
        // Databricks Photon stamps "parquet-mr compatible Photon version ..." — unknown, not old parquet-mr.
        if (std.mem.eql(u8, next, "compatible")) return null;
        if (!std.mem.eql(u8, next, "version")) return .{ .app = .mr, .version = null };
        return parseTail(.mr, &words, false);
    }
    if (std.mem.eql(u8, app, "delta-rs")) {
        if (!std.mem.eql(u8, words.next() orelse return null, "version")) return null;
        const tail = std.mem.trim(u8, words.rest(), spaces);
        if (std.mem.startsWith(u8, tail, "py-")) return parseTailText(.delta_rs_py, tail[3..], false);
        return parseTailText(.delta_rs, tail, false);
    }
    if (std.mem.eql(u8, app, "parquet-go")) {
        if (!std.mem.eql(u8, words.next() orelse return null, "version")) return null;
        const tail = std.mem.trim(u8, words.rest(), spaces);
        // xitongsys/parquet-go hardcodes "parquet-go version latest"; numbered versions are Apache arrow-go;
        // bare "parquet-go" (fraugster) returns null above.
        if (std.mem.startsWith(u8, tail, "latest") and
            (tail.len == 6 or std.mem.indexOfScalar(u8, spaces ++ "(", tail[6]) != null))
        {
            return if (validBuild(std.mem.trim(u8, tail[6..], spaces)))
                .{ .app = .xitongsys, .version = null }
            else
                null;
        }
        return parseTailText(.arrow_go, tail, false);
    }
    const kind: App = kind: {
        if (std.mem.eql(u8, app, "parquet-mr-trino")) break :kind .mr_trino;
        if (std.mem.eql(u8, app, "parquet-cpp")) break :kind .cpp;
        if (std.mem.eql(u8, app, "parquet-cpp-arrow")) break :kind .cpp_arrow;
        if (std.mem.eql(u8, app, "parquet-rs")) break :kind .rs;
        if (std.mem.eql(u8, app, "datafusion")) break :kind .datafusion;
        if (std.mem.eql(u8, app, "fastparquet-python")) break :kind .fastparquet;
        if (std.mem.eql(u8, app, "zpq")) break :kind .zpq;
        if (std.mem.eql(u8, app, "hardwood")) break :kind .hardwood;
        if (std.mem.eql(u8, app, "github.com/parquet-go/parquet-go")) break :kind .segment_parquet_go;
        if (std.mem.eql(u8, app, "Parquet.Net")) break :kind .parquet_net;
        return null;
    };
    return parseVersionKeyword(kind, &words, false);
}

fn parseVersionKeyword(kind: App, words: *std.mem.TokenIterator(u8, .any), allow_v: bool) Writer {
    if (!std.mem.eql(u8, words.next() orelse return .{ .app = kind, .version = null }, "version")) {
        return .{ .app = kind, .version = null };
    }
    return parseTail(kind, words, allow_v);
}

fn parseTail(kind: App, words: *std.mem.TokenIterator(u8, .any), allow_v: bool) Writer {
    return parseTailText(kind, std.mem.trim(u8, words.rest(), spaces), allow_v);
}

fn parseTailText(kind: App, tail: []const u8, allow_v: bool) Writer {
    const unknown: Writer = .{ .app = kind, .version = null };
    if (tail.len == 0) return unknown;
    // Segment parquet-go omits the space before "(build )": "version 0.25.0(build )".
    const end = std.mem.findAny(u8, tail, spaces ++ "(") orelse tail.len;
    const raw = if (allow_v and end > 1 and tail[0] == 'v') tail[1..end] else tail[0..end];
    const version = parseVersion(raw) orelse return unknown;
    const rest = std.mem.trim(u8, tail[end..], spaces);
    const starrocks = kind == .cpp_arrow and std.mem.startsWith(u8, rest, "starrocks-") and
        rest.len > "starrocks-".len and std.mem.findAny(u8, rest, spaces ++ "()") == null;
    if (!validBuild(rest) and !starrocks) return unknown;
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
    // JBoss/Quarkus releases (Hardwood) end with `.Final`; treat that suffix as the release itself.
    v.unknown = at != unknown and !std.mem.eql(u8, text[unknown..at], ".Final");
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
        "@dsnp/parquetjs",
        "parquet.js",
        "parquets",
        "php-parquet",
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
        "parquet-mr compatible Photon version 0.2 (build 19.2)",
        "parquet-rs",
        "parquet-rs version 40.0.0",
        "parquet-rs version 41.0.0-alpha",
        "delta-rs",
        "delta-rs version",
        "delta-rs version 0.31.1",
        "delta-rs version 0.32.0-rc.1",
        "delta-rs version py-",
        "delta-rs version py-0.32.0",
        "delta-rs version py-1.5.0",
        "delta-rs version py-1.5.1-rc.1",
        "delta-rs version py-1.7.0 trailing",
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
        "delta-rs version 0.32.0",
        "delta-rs version py-1.5.1",
        "delta-rs version py-1.7.0",
        "delta-rs version py-1.7.0 (build abc)",
        "parquet-go version 18.8.0",
        "zpq version 0.7.2",
        "hardwood version 1.1.0.Final (build 75d0120)",
    }) |by| try testing.expect(keepsListsWhole(by));
    try testing.expectEqual(Policy.trust, policy("parquet-rs version 40.0.0", .BYTE_ARRAY, null, .{}));
    try testing.expectEqual(Policy.trust, policy("parquet-cpp-arrow version 24.0.0", .BYTE_ARRAY, null, .{}));
}

test "writer statistics: numeric boundaries equal extrema and conservative CDH rejection" {
    const Case = struct { writer: []const u8, signed: bool = true, bytes: bool, equal_bytes: bool, nulls: bool = true };
    const spaced = " \tparquet-mr \n version \x0b 1.7.0rc99-SNAPSHOT \r ( build hash ) ";
    const cases = [_]Case{
        .{ .writer = "parquet-cpp version 1.2.9", .bytes = false, .equal_bytes = true, .nulls = false },
        .{ .writer = "parquet-cpp version 1.3.0", .bytes = true, .equal_bytes = true, .nulls = false },
        .{ .writer = "parquet-cpp version 1.3.0-SNAPSHOT", .bytes = true, .equal_bytes = true, .nulls = false },
        .{ .writer = "parquet-cpp version 1.10.0", .bytes = true, .equal_bytes = true, .nulls = false },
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
        const ctx: Context = .{ .trust_unknown = !c.nulls };
        try testing.expectEqual(c.signed, usable(c.writer, .INT64, null, ctx, "a", "b"));
        for ([_]schema.Type{ .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY }) |t| {
            try testing.expectEqual(c.bytes, usable(c.writer, t, null, ctx, "a", "b"));
            try testing.expectEqual(c.equal_bytes, usable(c.writer, t, null, ctx, "a", "a"));
        }
        try testing.expectEqual(c.bytes, usable(c.writer, .BYTE_ARRAY, null, ctx, null, null));
    }
}

test "writer statistics: zpq before 0.7.2 declines stats by default; --trust-stats believes them; 0.7.2+ is proven" {
    const statsLeaf = @import("test_fixtures.zig").statsLeaf;
    var date = statsLeaf(.INT32);
    date.logical_type = .{ .DATE = .{} };
    var u32_col = statsLeaf(.INT32);
    u32_col.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    var ts = statsLeaf(.INT64);
    ts.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } };
    var dec_ba = statsLeaf(.BYTE_ARRAY);
    dec_ba.converted_type = .DECIMAL;
    var dec_i64 = statsLeaf(.INT64);
    dec_i64.logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 4 } };
    var str = statsLeaf(.BYTE_ARRAY);
    str.logical_type = .{ .STRING = .{} };

    const cols = [_]struct { phys: schema.Type, elem: schema.SchemaElement }{
        .{ .phys = .INT32, .elem = statsLeaf(.INT32) },
        .{ .phys = .INT64, .elem = statsLeaf(.INT64) },
        .{ .phys = .INT32, .elem = date },
        .{ .phys = .BOOLEAN, .elem = statsLeaf(.BOOLEAN) },
        .{ .phys = .FLOAT, .elem = statsLeaf(.FLOAT) },
        .{ .phys = .DOUBLE, .elem = statsLeaf(.DOUBLE) },
        .{ .phys = .INT32, .elem = u32_col },
        .{ .phys = .INT64, .elem = ts },
        .{ .phys = .BYTE_ARRAY, .elem = dec_ba },
        .{ .phys = .INT64, .elem = dec_i64 },
        .{ .phys = .BYTE_ARRAY, .elem = str },
    };
    for ([_][]const u8{
        "zpq version 0.5.2",
        "zpq version 0.6.4",
        "zpq version 0.7.1",
        "zpq version 0.7.2-dev",
        "zpq version broken",
    }) |old| {
        for (cols) |c| {
            const se: schema.StoredElement = .{ .element = c.elem };
            try testing.expectEqual(Policy.absent, policy(old, c.phys, se, .{}));
            try testing.expectEqual(Policy.trust, policy(old, c.phys, se, .{ .trust_unknown = true }));
            const insp: Context = .{ .trust_unknown = true, .inspect = true };
            try testing.expectEqual(Policy.absent, policy(old, c.phys, se, insp));
        }
        // A known-defective `original.created.by` stays declined even under `--trust-stats`.
        const carried: Context = .{ .trust_unknown = true, .original_created_by = "@dsnp/parquetjs" };
        try testing.expectEqual(Policy.no_bounds, policy(old, .INT64, .{ .element = statsLeaf(.INT64) }, carried));
    }
    for ([_][]const u8{ "zpq version 0.7.2", "zpq version 0.8.0" }) |cur| {
        try testing.expect(!mayRestrict(cur));
        try testing.expectEqual(Policy.trust, policy(cur, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, .{}));
        try testing.expectEqual(Policy.trust, policy(cur, .BYTE_ARRAY, .{ .element = str }, .{}));
        try testing.expectEqual(Policy.trust, policy(cur, .INT64, .{ .element = ts }, .{}));
    }
}

test "writer statistics: mayRestrict separates proven writers from unknown and defective ones" {
    for ([_]?[]const u8{
        null,
        "",
        "unknown",
        "hyparquet",
        "@dsnp/parquetjs",
        "parquet.js",
        "parquets",
        "php-parquet",
        "parquet-mr compatible Photon version 0.2 (build 19.2)",
        "parquet-mr-trino",
        "parquet-mr-trino version 352 (build n/a)",
        "parquet-mr-trino version 483 (build n/a)",
        "parquet-cpp-velox version 0.0.0",
        "impala version 4.1.0-RELEASE (build abc)",
        "cudf version 24.12.00",
        "RAPIDS Spark Plugin",
        "parquet-go",
        "parquet-go version 18.3.0",
        "parquet-go version latest",
        "parquet-rs version 37.0.0",
        "datafusion version 42.0.0",
        "delta-rs",
        "delta-rs version 0.31.1",
        "delta-rs version py-1.5.0",
        "delta-rs version py-0.32.0",
        "delta-rs version py-1.5.1-rc.1",
        "delta-rs version broken",
        "ClickHouse v24.7.9.1-lts",
        "hardwood version 1.1.0.Beta2 (build abc)",
        "hardwood version 1.0.0.Final (build abc)",
        "zpq version 0.5.2",
        "zpq version 0.7.1",
        "zpq version broken",
        "parquet-mr version 1.9.0",
        "parquet-cpp version 1.5.1-SNAPSHOT",
        "parquet-cpp-arrow version 5.0.0",
        "parquet-cpp-arrow version broken",
        "github.com/parquet-go/parquet-go version 0.25.0(build )",
        "github.com/parquet-go/parquet-go version 0.27.0(build )",
        "github.com/parquet-go/parquet-go version broken",
        "Parquet.Net version 5.1.1 (build abc)",
        "Polars",
        "Polars version 2.2.0",
        "Polars (python) version 2.0.0 (build abc)",
        "Polars (python) version 2.1.0-rc.1 (build abc)",
        "Polars (standalone) version 0.55.1 (build abc)",
        "Polars (cli) version 0.55.2 (build abc)",
        "Arrow2 - Native Rust implementation of Arrow",
        "DuckDB",
        "DuckDB version v1.0.0 (build abc)",
    }) |by| try testing.expect(mayRestrict(by));

    for ([_][]const u8{
        "zpq version 0.7.2",
        "parquet-mr version 1.10.0",
        "parquet-mr version 1.13.1-dataproc",
        "parquet-mr version 1.10.1-databricks3",
        "parquet-mr version 1.10.1.2-databricks4",
        "parquet-mr-trino version 484 (build n/a)",
        "parquet-mr-trino version 485 (build n/a)",
        "parquet-cpp-arrow version 6.0.0",
        "parquet-cpp-arrow version 19.0.1 starrocks-3.5.0",
        "parquet-cpp-arrow version 24.0.0",
        "parquet-rs version 38.0.0",
        "parquet-rs version 53.2.0",
        "datafusion version 43.0.0",
        "datafusion version 56.0.0",
        "delta-rs version 0.32.0",
        "delta-rs version py-1.5.1",
        "delta-rs version py-1.7.0",
        "DuckDB version v1.1.0 (build abc)",
        "DuckDB version v2.0.1 (build 8d78114e90)",
        "Polars (python) version 2.1.0 (build abc)",
        "Polars (python) version 2.2.0 (build <unknown>)",
        "Polars (standalone) version 0.56.0 (build abc)",
        "Polars (cli) version 0.56.0 (build abc)",
        "fastparquet-python version 0.7.2 (build 111)",
        "fastparquet-python version 2026.11.0 (build 111)",
        "ClickHouse v24.8.4.1-lts",
        "ClickHouse v25.5.2.1-stable",
        "ClickHouse version 26.12.1 (build abc)",
        "parquet-go version 18.4.0",
        "parquet-go version 18.8.0 (build abc)",
        "github.com/parquet-go/parquet-go version 0.28.0(build )",
        "github.com/parquet-go/parquet-go version 0.34.2(build )",
        "hardwood version 1.1.0.Final (build 75d0120)",
    }) |by| try testing.expect(!mayRestrict(by));
}

test "writer statistics: three states (proven, unknown, defective) and Photon handling" {
    const statsLeaf = @import("test_fixtures.zig").statsLeaf;
    var f16_col = statsLeaf(.FIXED_LEN_BYTE_ARRAY);
    f16_col.type_length = 2;
    f16_col.logical_type = .{ .FLOAT16 = .{} };
    var dec_flba = statsLeaf(.FIXED_LEN_BYTE_ARRAY);
    dec_flba.type_length = 16;
    dec_flba.logical_type = .{ .DECIMAL = .{ .precision = 38, .scale = 6 } };
    var u32_col = statsLeaf(.INT32);
    u32_col.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    var str_col = statsLeaf(.BYTE_ARRAY);
    str_col.logical_type = .{ .STRING = .{} };

    // Unknown writers (including Photon, Velox, Impala, cuDF, future versioned hyparquet, old delta-rs, null):
    // default declines null_count and float bounds while keeping int/string/decimal/uint bounds;
    // trust_unknown (--trust-stats) trusts them completely.
    for ([_]?[]const u8{
        null,
        "",
        "unknown",
        "hyparquet version 1.0.0",
        "@dsnp/parquetjs version 2.0.0",
        "parquet.js version 1.0.0",
        "parquets version 1.0.0",
        "php-parquet version 1.0.0",
        "delta-rs",
        "delta-rs version 0.31.1",
        "delta-rs version py-1.5.0",
        "delta-rs version py-0.32.0",
        "parquet-mr compatible Photon version 0.2 (build 19.2)",
        "parquet-mr-trino",
        "parquet-mr-trino version 352 (build n/a)",
        "parquet-mr-trino version 483 (build n/a)",
        "parquet-mr-other version 1.0.0",
        "parquet-cpp-velox version 0.0.0",
        "impala version 4.1.0-RELEASE (build abc)",
        "cudf version 24.12.00",
        "RAPIDS Spark Plugin",
        "parquet-go",
        "parquet-go version 18.3.0",
        "hardwood version 1.1.0.Beta2 (build abc)",
    }) |by| {
        try testing.expectEqual(Policy.no_null_count, policy(by, .INT64, null, .{}));
        try testing.expectEqual(Policy.no_null_count, policy(by, .BYTE_ARRAY, .{ .element = str_col }, .{}));
        try testing.expectEqual(Policy.no_null_count, policy(by, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, .{}));
        try testing.expectEqual(Policy.no_null_count, policy(by, .INT32, .{ .element = u32_col }, .{}));
        try testing.expectEqual(Policy.absent, policy(by, .FLOAT, null, .{}));
        try testing.expectEqual(Policy.absent, policy(by, .DOUBLE, null, .{}));
        try testing.expectEqual(Policy.absent, policy(by, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, .{}));
        for ([_]schema.Type{ .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT32, .DOUBLE }) |t| {
            try testing.expectEqual(Policy.trust, policy(by, t, null, .{ .trust_unknown = true }));
        }
    }

    // Malformed known versions trigger defect rules even with trust_unknown = true.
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
    for (known_malformed) |by| for ([_]Context{ .{}, .{ .trust_unknown = true } }) |ctx| {
        try testing.expect(!usable(by, .BYTE_ARRAY, null, ctx, "a", "a"));
        try testing.expect(!usable(by, .FIXED_LEN_BYTE_ARRAY, null, ctx, "a", "b"));
        try testing.expectEqual(Policy.no_bounds, policy(by, .DOUBLE, null, .{ .trust_unknown = true }));
        try testing.expectEqual(ctx.trust_unknown, usable(by, .INT32, null, ctx, "a", "b"));
    };
    for ([_][]const u8{ "parquet-cpp", "parquet-cpp version garbage", "parquet-cpp version 1.3.bad" }) |by| {
        try testing.expectEqual(@as(?Version, null), parse(by).?.version);
        try testing.expect(!usable(by, .BYTE_ARRAY, null, .{ .trust_unknown = true }, "a", "b"));
        try testing.expect(usable(by, .BYTE_ARRAY, null, .{ .trust_unknown = true }, "a", "a"));
        try testing.expect(usable(by, .INT32, null, .{ .trust_unknown = true }, "a", "b"));
        try testing.expectEqual(Policy.absent, policy(by, .DOUBLE, null, .{}));
    }
    for ([_][]const u8{ "parquet-mr version 1", "parquet-mr version 1.7", "parquet-cpp version 1.2" }) |s|
        try testing.expect(!usable(s, .BYTE_ARRAY, null, .{ .trust_unknown = true }, "a", "b"));
    try testing.expectEqual(
        Policy.absent,
        policy("Polars (python) version broken", .DOUBLE, null, .{ .trust_unknown = true }),
    );
    try testing.expectEqual(
        Policy.no_null_or_exact,
        policy("parquet-cpp-arrow version broken", .BYTE_ARRAY, null, .{ .dictionary = true, .trust_unknown = true }),
    );
}

test "writer statistics: signed logical order is distinct from the physical byte order" {
    var e = @import("test_fixtures.zig").statsLeaf(.INT32);
    e.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    const old = "parquet-cpp version 1.2.0";
    const tu: Context = .{ .trust_unknown = true };
    try testing.expect(!usable(old, .INT32, .{ .element = e }, tu, "a", "b"));
    try testing.expect(usable(old, .INT32, .{ .element = e }, tu, "a", "a"));
    e.logical_type = null;
    e.converted_type = .UINT_32;
    try testing.expect(!usable(old, .INT32, .{ .element = e }, tu, "a", "b"));
    e.converted_type = .DATE;
    try testing.expect(usable(old, .INT32, .{ .element = e }, tu, "a", "b"));
    e.type = .FIXED_LEN_BYTE_ARRAY;
    e.converted_type = .DECIMAL;
    // parquet-cpp (PARQUET-1655) declines FLBA/BYTE_ARRAY DECIMAL bounds across all versions;
    // parquet-mr 1.8.0 trusts them.
    try testing.expectEqual(Policy.no_bounds, policy(old, .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, tu));
    try testing.expect(!usable("parquet-mr version 1.7.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "a"));
    try testing.expect(usable("parquet-mr version 1.8.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "b"));
    e.logical_type = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } };
    try testing.expect(usable("parquet-mr version 1.8.0", .FIXED_LEN_BYTE_ARRAY, .{ .element = e }, .{}, "a", "b"));
}

test "writer statistics: xitongsys, arrow-go, fraugster, Segment parquet-go" {
    for ([_]schema.Type{ .BOOLEAN, .INT32, .INT64, .FLOAT, .DOUBLE, .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY }) |t| {
        const is_float = t == .FLOAT or t == .DOUBLE;
        try testing.expectEqual(Policy.absent, policy("parquet-go version latest", t, null, .{}));
        try testing.expectEqual(Policy.absent, policy("parquet-go version latest", t, null, .{ .trust_unknown = true }));
        try testing.expectEqual(Policy.trust, policy("parquet-go version 18.4.0", t, null, .{}));
        try testing.expectEqual(Policy.trust, policy("parquet-go version 18.8.0 (build abc)", t, null, .{}));
        try testing.expectEqual(
            if (is_float) Policy.absent else Policy.no_null_count,
            policy("parquet-go", t, null, .{}),
        );
        try testing.expectEqual(Policy.trust, policy("parquet-go", t, null, .{ .trust_unknown = true }));
        const seg_old = "github.com/parquet-go/parquet-go version 0.25.0(build )";
        const seg_new = "github.com/parquet-go/parquet-go version 0.28.0(build )";
        try testing.expectEqual(if (is_float) Policy.no_bounds else Policy.trust, policy(seg_old, t, null, .{}));
        try testing.expectEqual(
            if (is_float) Policy.no_bounds else Policy.trust,
            policy(seg_old, t, null, .{ .trust_unknown = true }),
        );
        try testing.expectEqual(Policy.trust, policy(seg_new, t, null, .{}));
    }
}

test "writer statistics: Parquet.Net defects stay blocked under trust_unknown while unproven weak stats follow rule" {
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
        // Default: unknown weak stats (null_count, floats) + known defects (string equal_only, timestamp no_bounds).
        try testing.expectEqual(Policy.absent, policy(w, .INT64, .{ .element = ts_us }, .{}));
        try testing.expectEqual(Policy.absent, policy(w, .INT64, .{ .element = ts_ms }, .{}));
        try testing.expectEqual(Policy.no_null_count, policy(w, .INT64, .{ .element = time_us }, .{}));
        try testing.expectEqual(Policy.no_null_count, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, .{}));
        try testing.expectEqual(Policy.absent, policy(w, .DOUBLE, null, .{}));
        try testing.expectEqual(
            Policy.equal_only.combine(.no_null_count),
            policy(w, .BYTE_ARRAY, .{ .element = str_col }, .{}),
        );
        // Under trust_unknown (--trust-stats): unproven null_count/floats trust, known defects remain blocked.
        const tu: Context = .{ .trust_unknown = true };
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_us }, tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ns }, tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_us_ct }, tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ms }, tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ms_ct }, tu));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = time_us }, tu));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, tu));
        try testing.expectEqual(Policy.equal_only, policy(w, .BYTE_ARRAY, .{ .element = str_col }, tu));
        try testing.expect(!usable(w, .BYTE_ARRAY, .{ .element = str_col }, tu, "a", "\xef\xbc\x80"));
        try testing.expect(usable(w, .BYTE_ARRAY, .{ .element = str_col }, tu, "a", "a"));
        try testing.expectEqual(Policy.trust, policy(w, .BYTE_ARRAY, .{ .element = bin_col }, tu));
        try testing.expectEqual(Policy.trust, policy(w, .INT32, .{ .element = statsLeaf(.INT32) }, tu));
    }
}

test "writer statistics: Polars, Arrow2, PyArrow, DuckDB, parquet-mr, Trino, ClickHouse and Hardwood" {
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
    const v1_dict_tu: Context = .{ .footer_version = 1, .dictionary = true, .trust_unknown = true };
    const v2_dict_tu: Context = .{ .footer_version = 2, .dictionary = true, .trust_unknown = true };

    // Bare "Polars": unproven null_count by default; known defects stay blocked even with trust_unknown.
    try testing.expectEqual(Policy.absent, policy("Polars", .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .INT64, .{ .element = dec_i64 }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict));
    try testing.expectEqual(
        Policy.zero_null_only,
        policy("Polars", .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict_tu),
    );
    try testing.expectEqual(Policy.absent, policy("Polars", .FLOAT, .{ .element = statsLeaf(.FLOAT) }, v1_plain));
    try testing.expectEqual(Policy.absent, policy("Polars", .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_dict_tu));
    try testing.expectEqual(Policy.absent, policy("Polars", .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
    try testing.expectEqual(Policy.absent, policy("Polars", .INT32, .{ .element = u32_col }, v1_plain));
    try testing.expectEqual(
        Policy.no_bounds.combine(.zero_null_only),
        policy("Polars", .INT32, .{ .element = u32_col }, v1_dict_tu),
    );
    try testing.expectEqual(Policy.absent, policy("Polars", .INT64, .{ .element = u64_col }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .INT32, .{ .element = u8_col }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .INT32, .{ .element = u16_col }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v2_plain));
    try testing.expectEqual(Policy.no_null_or_exact, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v1_dict));
    try testing.expectEqual(Policy.no_null_or_exact, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v2_dict));
    const v1_dict_str_tu = policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu);
    try testing.expectEqual(Policy.inexact_bounds.combine(.zero_null_only), v1_dict_str_tu);
    try testing.expect(v1_dict_str_tu.acceptsNullCount(0));
    try testing.expect(!v1_dict_str_tu.acceptsNullCount(1));
    try testing.expectEqual(Policy.no_null_or_exact, policy("Polars", .BYTE_ARRAY, .{ .element = str_col }, v2_dict_tu));

    // Versioned Polars: < 2.1.0 (python) and < 0.56.0 (standalone/cli) decline floats, u32/u64, and unproven nulls.
    const p200 = "Polars (python) version 2.0.0 (build 22a147de)";
    const p210_rc = "Polars (python) version 2.1.0-rc.1 (build abc)";
    const p210 = "Polars (python) version 2.1.0 (build abc)";
    const prust_old = "Polars (standalone) version 0.55.1 (build abc)";
    const pcli_old = "Polars (cli) version 0.55.2 (build <unknown>)";
    const prust_new = "Polars (standalone) version 0.56.0 (build abc)";
    for ([_][]const u8{ p200, p210_rc, prust_old, pcli_old }) |w| {
        try testing.expectEqual(Policy.absent, policy(w, .FLOAT, .{ .element = statsLeaf(.FLOAT) }, v1_plain));
        try testing.expectEqual(Policy.absent, policy(w, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_dict_tu));
        try testing.expectEqual(Policy.absent, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
        try testing.expectEqual(Policy.absent, policy(w, .INT32, .{ .element = u32_col }, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = u64_col }, v1_dict_tu));
        try testing.expectEqual(Policy.no_null_count, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v2_dict_tu));
    }
    for ([_][]const u8{ p210, prust_new }) |w| {
        try testing.expectEqual(Policy.trust, policy(w, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT32, .{ .element = u32_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = u64_col }, v1_plain));
    }

    // Arrow2: same faults regardless of footer version (v1 or v2).
    const a2 = "Arrow2 - Native Rust implementation of Arrow";
    try testing.expectEqual(Policy.absent, policy(a2, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.absent, policy(a2, .DOUBLE, .{ .element = statsLeaf(.DOUBLE) }, v1_dict_tu));
    try testing.expectEqual(Policy.no_bounds, policy(a2, .INT32, .{ .element = u32_col }, v1_dict_tu));
    try testing.expectEqual(Policy.no_null_or_exact, policy(a2, .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu));
    try testing.expectEqual(Policy.no_null_count, policy(a2, .BYTE_ARRAY, .{ .element = str_col }, v1_plain));

    // PyArrow (parquet-cpp 1.5.1-SNAPSHOT, parquet-cpp-arrow < 6.0.0): floats proven; null_count proven >= 6.0.0.
    const pa3 = "parquet-cpp version 1.5.1-SNAPSHOT";
    const pa4 = "parquet-cpp-arrow version 4.0.0";
    const pa5 = "parquet-cpp-arrow version 5.0.0";
    const pa6 = "parquet-cpp-arrow version 6.0.0";
    try testing.expectEqual(Policy.absent, policy(pa3, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy(pa3, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_dict_tu));
    try testing.expectEqual(Policy.no_null_count, policy(pa3, .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy(pa3, .INT64, .{ .element = dec_i64 }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy(pa4, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy(pa4, .DOUBLE, null, v1_plain));
    for ([_][]const u8{ pa3, pa4, pa5 }) |w| {
        try testing.expectEqual(Policy.no_null_or_exact, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v1_dict));
        try testing.expectEqual(Policy.no_null_or_exact, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu));
        try testing.expectEqual(Policy.no_null_count, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict_tu));
    }
    try testing.expectEqual(Policy.trust, policy(pa6, .BYTE_ARRAY, .{ .element = str_col }, v1_dict));
    try testing.expectEqual(Policy.trust, policy(pa6, .DOUBLE, null, v1_plain));

    // Bare "DuckDB" declines null_count even under trust_unknown, while float bounds stay proven.
    try testing.expectEqual(Policy.no_null_count, policy("DuckDB", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("DuckDB", .DOUBLE, null, v1_dict_tu));
    try testing.expectEqual(Policy.no_null_count, policy("DuckDB", .INT64, null, v1_dict_tu));
    try testing.expectEqual(Policy.trust, policy("DuckDB version v1.1.0 (build abc)", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("DuckDB version v1.0.0 (build abc)", .DOUBLE, null, v1_plain));

    // parquet-mr < 1.10.0 declines FLOAT/DOUBLE bounds (PARQUET-1246) while keeping proven null_count >= 1.0.0.
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.9.0", .FLOAT, null, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.9.0", .DOUBLE, null, v1_dict_tu));
    try testing.expectEqual(Policy.no_bounds, policy("parquet-mr version 1.10.0-SNAPSHOT", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.trust, policy("parquet-mr version 1.10.0", .FLOAT, null, v1_plain));
    try testing.expectEqual(Policy.trust, policy("parquet-mr version 1.10.0", .DOUBLE, null, v1_plain));

    // Proven Trino 484+, StarRocks (Arrow C++), ClickHouse (both banners), Hardwood 1.1.0.Final, fastparquet,
    // parquet-rs, DataFusion.
    for ([_][]const u8{
        "parquet-mr-trino version 484 (build n/a)",
        "parquet-cpp-arrow version 19.0.1 starrocks-3.5.0",
        "ClickHouse v24.8.4.1-lts",
        "ClickHouse version 26.12.1 (build abc)",
        "hardwood version 1.1.0.Final (build 75d0120)",
        "fastparquet-python version 0.7.2 (build 111)",
        "parquet-rs version 38.0.0",
        "datafusion version 43.0.0",
        "delta-rs version 0.32.0",
        "delta-rs version py-1.5.1",
        "delta-rs version py-1.7.0",
    }) |w| {
        try testing.expectEqual(Policy.trust, policy(w, .DOUBLE, null, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, null, v1_plain));
    }
    // hyparquet (unversioned): declines BYTE_ARRAY/FLBA and INT32 DECIMAL bounds even when equal or under
    // trust_unknown, while keeping signed integer and INT64 DECIMAL bounds.
    var dec_i32 = statsLeaf(.INT32);
    dec_i32.logical_type = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } };
    var dec_i32_ct = statsLeaf(.INT32);
    dec_i32_ct.converted_type = .DECIMAL;
    try testing.expectEqual(Policy.absent, policy("hyparquet", .BYTE_ARRAY, .{ .element = str_col }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("hyparquet", .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu));
    try testing.expect(!usable("hyparquet", .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu, "a", "a"));
    try testing.expectEqual(Policy.no_bounds, policy("hyparquet", .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, v1_dict_tu));
    try testing.expectEqual(Policy.absent, policy("hyparquet", .INT32, .{ .element = dec_i32 }, v1_plain));
    try testing.expectEqual(Policy.no_bounds, policy("hyparquet", .INT32, .{ .element = dec_i32 }, v1_dict_tu));
    try testing.expectEqual(Policy.no_bounds, policy("hyparquet", .INT32, .{ .element = dec_i32_ct }, v1_dict_tu));
    try testing.expect(!usable("hyparquet", .INT32, .{ .element = dec_i32 }, v1_dict_tu, "aaaa", "aaaa"));
    try testing.expectEqual(Policy.no_null_count, policy("hyparquet", .INT32, .{ .element = statsLeaf(.INT32) }, v1_plain));
    try testing.expectEqual(Policy.no_null_count, policy("hyparquet", .INT64, .{ .element = dec_i64 }, v1_plain));
    try testing.expectEqual(Policy.trust, policy("hyparquet", .INT64, .{ .element = dec_i64 }, v1_dict_tu));
    try testing.expectEqual(Policy.absent, policy("hyparquet", .DOUBLE, null, v1_plain));
    try testing.expectEqual(Policy.trust, policy("hyparquet", .DOUBLE, null, v1_dict_tu));
    // JS parquetjs family and php-parquet (unversioned): decline all bounds (including signed ints, dates, and
    // equal bounds, even under trust_unknown) while leaving null_count under the unknown-writer rule.
    var date_col = statsLeaf(.INT32);
    date_col.logical_type = .{ .DATE = .{} };
    var ts_ms = statsLeaf(.INT64);
    ts_ms.converted_type = .TIMESTAMP_MILLIS;
    for ([_][]const u8{ "@dsnp/parquetjs", "parquet.js", "parquets", "php-parquet" }) |w| {
        try testing.expectEqual(Policy.absent, policy(w, .INT32, .{ .element = statsLeaf(.INT32) }, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT32, .{ .element = statsLeaf(.INT32) }, v1_dict_tu));
        try testing.expectEqual(Policy.absent, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = statsLeaf(.INT64) }, v1_dict_tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT32, .{ .element = date_col }, v1_dict_tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .INT64, .{ .element = ts_ms }, v1_dict_tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu));
        try testing.expectEqual(Policy.no_bounds, policy(w, .DOUBLE, null, v1_dict_tu));
        try testing.expect(!usable(w, .INT64, null, v1_dict_tu, "aaaaaaaa", "aaaaaaaa"));
        try testing.expect(!usable(w, .BYTE_ARRAY, .{ .element = str_col }, v1_dict_tu, "a", "a"));
    }
    // Segment github.com/parquet-go/parquet-go < 0.28.0 declines FLOAT/DOUBLE/FLOAT16 bounds.
    for ([_][]const u8{
        "github.com/parquet-go/parquet-go version 0.24.0(build )",
        "github.com/parquet-go/parquet-go version 0.27.0(build )",
        "github.com/parquet-go/parquet-go version 0.28.0-rc.1(build )",
    }) |w| {
        try testing.expectEqual(Policy.no_bounds, policy(w, .FLOAT, null, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .DOUBLE, null, v1_plain));
        try testing.expectEqual(Policy.no_bounds, policy(w, .FIXED_LEN_BYTE_ARRAY, .{ .element = f16_col }, v1_plain));
        try testing.expectEqual(Policy.trust, policy(w, .INT64, null, v1_plain));
    }
    try testing.expectEqual(
        Policy.absent,
        policy("github.com/parquet-go/parquet-go version 0.28.0(bad )", .DOUBLE, null, v1_plain),
    );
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
        Policy.absent,
        policy(rewriter, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, .{
            .footer_version = 1,
            .original_created_by = "parquet-cpp version 1.5.1-SNAPSHOT",
        }),
    );
    try testing.expectEqual(
        Policy.no_bounds,
        policy(rewriter, .FIXED_LEN_BYTE_ARRAY, .{ .element = dec_flba }, .{
            .footer_version = 1,
            .original_created_by = "parquet-cpp version 1.5.1-SNAPSHOT",
            .trust_unknown = true,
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
    // Rewritten unknown writer loses null_count and floats by default, and is trusted under trust_unknown.
    try testing.expectEqual(
        Policy.absent,
        policy(rewriter, .DOUBLE, null, .{
            .footer_version = 1,
            .original_created_by = "parquet-mr compatible Photon version 0.2 (build 19.2)",
        }),
    );
    try testing.expectEqual(
        Policy.trust,
        policy(rewriter, .DOUBLE, null, .{
            .footer_version = 1,
            .original_created_by = "parquet-mr compatible Photon version 0.2 (build 19.2)",
            .trust_unknown = true,
        }),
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
        Policy.no_bounds,
        policy(rewriter, .BYTE_ARRAY, .{ .element = str_col }, .{
            .footer_version = 1,
            .original_created_by = "hyparquet",
            .trust_unknown = true,
        }),
    );
    for ([_][]const u8{ "@dsnp/parquetjs", "parquet.js", "parquets", "php-parquet" }) |w| {
        try testing.expectEqual(
            Policy.no_bounds,
            policy(rewriter, .INT64, null, .{
                .footer_version = 1,
                .original_created_by = w,
                .trust_unknown = true,
            }),
        );
    }
    try testing.expectEqual(
        Policy.trust,
        policy(rewriter, .DOUBLE, null, .{ .footer_version = 1, .original_created_by = "parquet-mr version 1.15.2" }),
    );
}
