//! Bind the input once. No worker or plan carries a format-specific type.
const std = @import("std");
const C = @import("contract.zig");
const local = @import("read/local.zig");
const Diag = @import("../core/diag.zig").Diag;
pub const MemoryFile = @import("read/describe.zig").MemoryFile;

const has_host = @import("read/host.zig").has_host;
pub const Address = @import("read/host.zig").Address;
pub const Transport = @import("read/host.zig").Transport;
pub const Endings = @import("read/tail_cache.zig").Endings;
const Report = @import("../core/remote_url.zig").Report;

pub const open: C.Open = dispatch;

fn dispatch(
    ctx: ?*anyopaque,
    lease: C.Lease,
    src: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
    evaluator: C.Evaluator,
    lent: C.Lent,
) !C.Reader {
    if (comptime has_host) {
        if (src.versions.len != 0 and src.versions.len != @max(1, src.paths.len)) return error.InvalidSourceVersions;
        // What the caller holds in memory may have any name, so a source that was described knows better.
        const path = if (src.paths.len == 0) src.name else src.paths[0];
        const far = if (src.opened != null) src.remote else @import("read/object.zig").isRemote(path);
        if (far) return @import("read/remote.zig").open(ctx, lease, src, plan, workers, cuts, evaluator, lent);
    }
    return local.open(ctx, lease, src, plan, workers, cuts, evaluator, lent);
}

pub fn describe(
    transport: ?*anyopaque,
    arena: std.mem.Allocator,
    brief: std.mem.Allocator,
    endings: ?*Endings,
    name: []const u8,
) !C.Source {
    return describeMany(transport, arena, brief, endings, &.{name}, .{}, null);
}

/// All that the footer of an object says, for who wants nothing else of it.
pub fn remoteFooter(t: *Transport, a: std.mem.Allocator, path: []const u8) !@import("../core/schema.zig").FileMetaData {
    if (comptime !has_host) return error.UnsupportedSource;
    const store = @import("read/object.zig");
    const end: store.End = try .fetch(t, a, try store.literal(a, path), std.math.maxInt(usize), null);
    return @import("../core/parquet/metadata.zig").openFooter(a, end.footer());
}

/// Expand one local, S3, or Azure path or basename `*` glob into sorted addresses.
pub fn expandGlob(t: *Transport, a: std.mem.Allocator, pattern: []const u8, to: Report) ![]const Address {
    if (comptime !has_host) return error.UnsupportedSource;
    return @import("read/glob.zig").expand(t, a, pattern, to);
}

/// `endings` keeps what later looks at the same files want too. Without it they ask again. `diag` hears which of the
/// files an error is about.
pub fn describeMany(
    transport: ?*anyopaque,
    arena: std.mem.Allocator,
    brief: std.mem.Allocator,
    endings: ?*Endings,
    inputs: []const []const u8,
    use: Use,
    diag: ?*Diag,
) !C.Source {
    if (comptime !has_host) return error.UnsupportedSource;
    return @import("read/describe.zig").describeMany(transport, arena, brief, endings, inputs, use, diag) catch |err| {
        explain(transport, err, diag);
        return err;
    };
}

/// A repeated object needs one strong validator. Local files use their file system stamp.
pub fn exactVersion(path: []const u8, version: []const u8) bool {
    if (version.len == 0) return false;
    if (comptime !has_host) return true;
    const store = @import("read/object.zig");
    return !store.isRemote(path) or store.isExact(version);
}

/// What a file is called in a source and in messages: as it was given, without the key that its URL may hold.
pub fn publicName(path: []const u8) []const u8 {
    return if (comptime has_host) @import("read/object.zig").publicName(path) else path;
}

pub const Use = @import("read/describe.zig").Use;
pub const Piece = @import("read/describe.zig").Piece;
pub const describeMemory = @import("read/describe.zig").describeMemory;
pub const withoutRows = @import("read/describe.zig").withoutRows;

/// See `learn.zig`.
pub fn learn(
    transport: ?*anyopaque,
    arena: std.mem.Allocator,
    brief: std.mem.Allocator,
    source: C.Source,
    columns: []const C.ColumnId,
    diag: ?*Diag,
) !C.Source {
    return @import("read/learn.zig").learn(transport, arena, brief, source, columns, diag) catch |err| {
        explain(transport, err, diag);
        return err;
    };
}

/// If `err` is what a store across the network said about `diag.input`, add its own words.
pub fn explain(transport: ?*anyopaque, err: anyerror, diag: ?*Diag) void {
    if (comptime !has_host) return;
    if (diag) |d| if (transport) |ctx| (Transport.of(ctx) catch return).explain(err, d);
}
pub const keySpans = @import("read/key_spans.zig").of;
pub const sourceElements = @import("read/snapshot.zig").sourceElements;

/// Which record of a CSV file is wrong, for `Diag`. Nothing for other files.
pub fn explainCsv(a: std.mem.Allocator, source: C.Source, at: C.Place, err: anyerror, diag: *Diag) void {
    if (comptime has_host) local.explainCsv(a, source, at, err, diag);
}

pub fn isCsv(src: C.Source) bool {
    return switch ((@import("read/snapshot.zig").file(src, 0) orelse return false).format) {
        .parquet => false,
        .csv => true,
    };
}

/// The types found in the columns of a CSV file, by place in the schema of its source. Null if the source is anything but
/// one CSV file, and for a column that the query doesn't use.
pub fn csvType(src: C.Source, column: usize) ?@import("../core/csv/types.zig").Type {
    if (src.paths.len != 1) return null;
    const csv = switch ((@import("read/snapshot.zig").file(src, 0) orelse return null).format) {
        .parquet => return null,
        .csv => |cfg| cfg,
    };
    if (csv.asked) |asked| if (!asked[column]) return null;
    return csv.types[column];
}

/// Root schema element name of file 0 of a Parquet source (e.g. `"duckdb_schema"` or `"schema"`), or null.
pub fn rootName(src: C.Source) ?[]const u8 {
    const meta = switch ((@import("read/snapshot.zig").file(src, 0) orelse return null).format) {
        .parquet => |its| its.meta,
        .csv => return null,
    };
    return if (meta.schema.items.len > 0) meta.schema.items[0].name else null;
}
