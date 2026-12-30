//! What describe read once and every open of the same source uses again. It lives in the bound query's arena and holds
//! no mapping, connection or credentials, so nothing has to be closed. Its footers belong to `Source.versions`: bytes
//! read later must come from the same versions.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const Footer = @import("footer.zig").Footer;
const csv_scan = @import("../../core/csv/scan.zig");
const csv_types = @import("../../core/csv/types.zig");
const csv = @import("csv.zig");
const Address = @import("host.zig").Address;
const Endings = @import("tail_cache.zig").Endings;

pub const InputFormat = enum { auto, parquet, csv };
pub const Codec = schema.CompressionCodec;
/// What a file is, once somebody has looked.
pub const Kind = enum { parquet, csv };

/// Resolved CSV dialect and header settings carried from `describe` to `local.open`.
pub const CsvConfig = struct {
    dialect: csv_scan.Dialect = .{},
    header: bool = true,
    /// Of all its columns. Nobody has looked at the values of one that isn't in `asked`.
    types: []const csv_types.Type = &.{},
    nulls: []const []const u8 = &.{},
    /// The columns whose type was given and not inferred, by place in the file. None if empty.
    pinned: []const bool = &.{},
    /// Only a sample gave the types of the others.
    strict: bool = false,
    /// Where its records are. Null if nobody has looked.
    parts: ?[]const csv.Part = null,
    /// How the first record that can't be read is refused.
    broken: ?anyerror = null,
    /// The columns whose type holds all of their values. All if null.
    asked: ?[]const bool = null,
    /// The columns whose type was given or found in a sample, and which may have a value that isn't of it. Whoever reads
    /// one has to look at all of its values, even to say only where there is one. None if empty.
    may_not_fit: []const bool = &.{},
};

/// One per path, in order.
pub const Snapshot = struct {
    files: []const File,
    /// How many threads may read footers in `learn`. One if somebody has set a limit for the query's memory: what is
    /// read early leaves the arena with other blocks, and near a limit a query has to need the same as with one thread.
    workers: usize = 1,
    /// Whether they store some column as different types. All of them are read as one that holds the values of each.
    apart: bool = false,

    /// The rows and row groups of all files. A CSV file has rows alone.
    pub fn counts(snap: *const Snapshot) struct { rows: u64, groups: u64 } {
        var rows: u64 = 0;
        var groups: u64 = 0;
        for (snap.files) |one| {
            switch (one.format) {
                .csv => |cfg| for (cfg.parts orelse &.{}) |part| {
                    rows +|= part.rows;
                },
                .parquet => |its| if (its.footer) |footer| for (footer.kept.groups) |group| {
                    rows +|= group.count() catch 0;
                    groups += 1;
                },
            }
        }
        return .{ .rows = rows, .groups = groups };
    }
};

pub const Span = C.Piece.Span;

/// What is known of a file because of its format. Whoever wants any of it has to say what to do with each.
pub const Format = union(Kind) {
    parquet: Parquet,
    csv: CsvConfig,
};

pub const Parquet = struct {
    /// The schema alone, settled with those of the other files.
    meta: *const schema.FileMetaData,
    /// What a query needs of the row groups, once learn.zig knows which columns that is.
    footer: ?Footer = null,
    /// The footer's bytes, without the trailer.
    footer_len: usize,
    /// Only these of its row groups belong to the source. For everybody else it has no others.
    span: Span = .all,
    /// Its end, for as long as there is room for that.
    kept: ?Endings.Kept = null,
};

pub const File = struct {
    format: Format,
    len: usize,
    /// A file that the caller holds in memory.
    whole: ?[]const u8 = null,
    /// Remote open address (may carry SAS or snapshot/version query); stays private to `src/engine/read/`.
    address: ?Address = null,

    /// What is known of a file of a remote source: describe takes no CSV file from afar.
    pub fn afar(f: *const File) error{CsvRemoteInput}!Parquet {
        return switch (f.format) {
            .parquet => |its| its,
            .csv => error.CsvRemoteInput,
        };
    }
};

/// Null for a source that describe didn't make.
pub fn all(src: C.Source) ?*const Snapshot {
    return @ptrCast(@alignCast(src.opened orelse return null));
}

/// What is known of path `i`; null for a source that describe didn't make.
pub fn file(src: C.Source, i: usize) ?File {
    return (all(src) orelse return null).files[i];
}

/// The version of path `i` that describe saw; null when unknown.
pub fn version(src: C.Source, i: usize) ?[]const u8 {
    if (src.versions.len == 0 or src.versions[i].len == 0) return null;
    return src.versions[i];
}

/// The address of remote path `i` for opening/reopening; falls back to `Address.of(path)` when describe didn't set one.
pub fn address(src: C.Source, i: usize) Address {
    if (file(src, i)) |f| if (f.address) |addr| return addr;
    const path = if (src.paths.len == 0) src.name else src.paths[i];
    return .of(path);
}

pub fn firstParquet(src: C.Source) ?Parquet {
    return switch ((file(src, 0) orelse return null).format) {
        .parquet => |p| p,
        .csv => null,
    };
}

/// The codec that most bytes of a Parquet source's columns are packed with, of those that zpq writes. SNAPPY if none
/// is, and null for CSV.
pub fn mainCodec(gpa: std.mem.Allocator, src: C.Source) !?Codec {
    const snap = all(src) orelse return null;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var bytes: std.enums.EnumArray(Codec, ?i64) = .initFill(null);
    for (snap.files) |f| {
        const footer = (if (f.format == .parquet) f.format.parquet.footer else return null) orelse continue;
        for (0..footer.kept.groups.len) |n| {
            defer _ = arena.reset(.retain_capacity);
            const rg = try footer.kept.few(arena.allocator(), footer.meta, n, footer.kept.columns);
            for (rg.columns.items) |chunk| {
                const cm = chunk.meta_data orelse continue;
                if (cm.codec == .LZO or cm.codec == .BROTLI) continue;
                const sum = bytes.getPtr(if (cm.codec == .LZ4) .LZ4_RAW else cm.codec);
                sum.* = (sum.* orelse 0) +| @max(cm.total_compressed_size, 0);
            }
        }
    }
    var best: Codec = .SNAPPY;
    var most: i64 = -1;
    for (std.enums.values(Codec)) |codec| if (bytes.get(codec)) |n| if (n > most) {
        most, best = .{ n, codec };
    };
    return best;
}

/// Each output slot already traces to the same input slot. Check the whole tree too, including group names and
/// optionality. The root's name and repetition describe no column.
pub fn schemaNotes(input: Parquet, out: []const schema.SchemaElement) []const u8 {
    const notes = (input.footer orelse return "").kept.notes orelse return "";
    const stored = input.meta.asStored().schema.items;
    if (stored.len != out.len) return "";
    for (stored, out, 0..) |*a, *b, i| {
        if (a.num_children != b.num_children or a.field_id != b.field_id) return "";
        if (i != 0 and !std.mem.eql(u8, a.name, b.name)) return "";
        if (i != 0 and !@import("../../core/parquet/metadata.zig").sameDeclaration(a, b)) return "";
    }
    return notes;
}

/// Settled Parquet `SchemaElement`s of source column `col` and before it of the groups around it, from the outermost
/// (file 0, already settled across all files by `describe`). None for CSV or sources without a Parquet snapshot.
pub fn sourceElements(a: std.mem.Allocator, src: C.Source, col: C.ColumnId) ![]const schema.SchemaElement {
    const meta = (firstParquet(src) orelse return &.{}).meta;
    const items = meta.schema.items;
    var walk: schema.LeafIterator = undefined;
    const leaf = meta.leafAt(col.index(), &walk) orelse return &.{};
    const own = (@intFromPtr(leaf.element) - @intFromPtr(items.ptr)) / @sizeOf(schema.SchemaElement);
    var out: std.ArrayList(schema.SchemaElement) = .empty;
    for (leaf.top..own) |at| if (after(items, at) > own) try out.append(a, items[at]);
    try out.append(a, items[own]);
    return out.items;
}

/// Where the first element is that isn't in the group at `at`, or is behind that column.
fn after(items: []const schema.SchemaElement, at: usize) usize {
    var next = at + 1;
    for (0..@intCast(@max(0, items[at].num_children orelse 0))) |_| {
        if (next >= items.len) break;
        next = after(items, next);
    }
    return next;
}
