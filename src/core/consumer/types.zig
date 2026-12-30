const std = @import("std");
const spawn = @import("../spawn.zig");
const schema = @import("../schema.zig");
const page_mod = @import("../parquet/page.zig");
/// Whole-RG byte window. The consumer slices per-column from this:
///
///     col_off = col.data_page_offset - byte_origin
///     chunk   = bytes[col_off .. col_off + total_compressed_size]
///
/// `byte_origin` is the absolute offset (in the source file) where
/// `bytes[0]` lives. Local readers pass `byte_origin = 0` and `bytes = file_bytes`;
/// remote readers pass the fetched range's start offset and bytes.
pub const RGSrc = struct {
    bytes: []const u8,
    byte_origin: u64,
    /// The input file `bytes` are read from, open, when it is a local file: a byte copy can then go by range copy.
    fd: ?std.posix.fd_t = null,
    /// The chunks' offsets are the input file's own (a local file), not positions in a buffer of fetched ranges (S3):
    /// a byte copy keeps its runs at those offsets modulo `fastpath.share_block`, whatever `fd` holds.
    file_offsets: bool = false,
    /// Add to rebased chunk offsets for file-copy placement; byte_origin still governs buffer slicing.
    file_offset_delta: usize = 0,
    /// The pages of one chunk, where they come one at a time. Only a `SliceReader` takes them so; `bytes` is empty.
    more: ?page_mod.PageReader.More = null,
};

/// The column chunk this thread last began to decode. A marker, not a scope: set as each chunk (or slice) starts, and
/// read only once a decode error has ended the query, so it names where that error was raised. A worker hands its own
/// to the thread that reports the error (`decodeFailure`, `setDecodeFailure`), which names the file, row group,
/// column path and page of the message.
pub const DecodeSite = struct {
    rg: *const schema.RowGroup,
    column: usize,
    page: ?u32 = null,
    encoding: ?schema.Encoding = null,
    value: ?i128 = null,
};
threadlocal var decode_site: ?DecodeSite = null;

/// Mark `column` of `rg` as this thread's chunk. Its page is unknown until a page begins, so a slice reader that
/// re-marks its column per slice, interleaved with other columns' readers, never reports another column's page.
pub fn enterChunk(rg: *const schema.RowGroup, column: usize) void {
    if (spawn.forget.load(.monotonic) == null) spawn.forget.store(forgetDecodeSite, .release);
    decode_site = .{ .rg = rg, .column = column };
    page_mod.last_page = null;
    page_mod.last_encoding = null;
    page_mod.last_value = null;
    page_mod.last_refused = null;
}

/// This thread's decode site, with the page it last began, for a worker to hand over with its error.
pub fn decodeFailure() ?DecodeSite {
    var site = decode_site orelse return null;
    site.page = page_mod.last_page;
    site.encoding = page_mod.last_encoding;
    site.value = page_mod.last_value;
    return site;
}

/// What the page this thread last began takes unpacked, if there was no memory for it.
pub fn refusedPage() ?usize {
    return page_mod.last_refused;
}

/// The thread pool calls this between two jobs on one thread.
fn forgetDecodeSite() void {
    setDecodeFailure(null);
}

/// Adopt a worker's failure site as this thread's; null clears it (a query's start).
pub fn setDecodeFailure(site: ?DecodeSite) void {
    decode_site = site;
    page_mod.last_page = if (site) |s| s.page else null;
    page_mod.last_encoding = if (site) |s| s.encoding else null;
    page_mod.last_value = if (site) |s| s.value else null;
    page_mod.last_refused = null;
}

/// Errors raised by reading a column chunk's pages, whose message names where: the corrupt or unsupported encodings
/// a page can hold, not the query's own failures (overflow, memory) that a decode site would mislabel.
pub fn isDecodeError(err: anyerror) bool {
    const names = [_][]const u8{
        "UnexpectedPage",       "DictionaryMissing",          "UnexpectedDictionaryPage", "ShortDecode",
        "DefLevelsMismatch",    "BadPageHeader",              "BadPageCount",             "DecompressionFailed",
        "SizeMismatch",         "NegativeSize",               "MissingChunkBytes",        "UnexpectedEndOfChunk",
        "LevelOutOfRange",      "IntOutOfRange",              "PageLargerThanChunk",      "UnsupportedEncoding",
        "UnsupportedPageType",  "PageValueCountExceedsChunk", "DictionaryLargerThanPage", "UnsupportedCodec",
        "InvalidColumnOffsets", "ColumnMetaMissing",          "IntegerNotDouble",         "IntegerNotBigint",
        "IndexDisagrees",       "InvalidBinaryValue",
    };
    for (names) |n| if (std.mem.eql(u8, n, @errorName(err))) return true;
    return false;
}
