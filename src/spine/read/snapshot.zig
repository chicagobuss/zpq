//! What describe read once and every open of the same source uses again. It lives in the bound query's arena and holds
//! no mapping, connection or credentials, so nothing has to be closed. Its footers belong to `Source.versions`: bytes
//! read later must come from the same versions.
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const csv_scan = @import("../../core/csv/scan.zig");

pub const InputFormat = enum { auto, parquet, csv };

/// Resolved CSV dialect and header settings carried from `describe` to `local.open`.
pub const CsvConfig = struct {
    dialect: csv_scan.Dialect = .{},
    header: bool = true,
    nulls: []const []const u8 = &.{},
};

/// One per path, in order.
pub const Snapshot = struct { files: []const File };
/// `meta` is null for CSV, which has no footer. `csv` is non-null for CSV files. `whole` is all of a small remote file,
/// which came with its footer.
pub const File = struct {
    meta: ?*const schema.FileMetaData = null,
    csv: ?CsvConfig = null,
    len: usize,
    whole: ?[]const u8 = null,
};

/// What describe kept of path `i`; null for a source made in another way.
pub fn file(src: C.Source, i: usize) ?File {
    const s: *const Snapshot = @ptrCast(@alignCast(src.opened orelse return null));
    return s.files[i];
}

/// The version of path `i` that describe saw; null when unknown.
pub fn version(src: C.Source, i: usize) ?[]const u8 {
    if (src.versions.len == 0 or src.versions[i].len == 0) return null;
    return src.versions[i];
}
