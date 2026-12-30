//! What a read did without, for tests to see: the answer is the same either way. Nothing is counted outside of them.
const std = @import("std");
const builtin = @import("builtin");

pub const What = enum {
    /// Entries of a footer that were parsed, one for each column and row group.
    footer_entries,
    /// Row groups that no tile was made of, because a dictionary has none of the wanted values.
    ruled_out_by_dictionary,
    /// Runs of pages that no tile was made of, because the page index has none of the wanted values in them.
    ruled_out_by_page,
    /// Row groups that weren't read, because a Bloom filter has none of the wanted values though the footer allows them.
    ruled_out_by_bloom,
    /// Row groups that weren't read, because their footer leaves only a NaN and their values have none.
    ruled_out_by_nan,
    /// Row groups of which one column came alone, and those of them that then came whole.
    column_first,
    column_undecided,
    /// Row groups that fetched deciding columns before payload, and those dropped with no surviving rows.
    filter_first,
    filter_pruned,
    /// Chunks that weren't in memory and that the kernel was told of before anybody read them.
    told_ahead,
    /// The bytes of those that the kernel was told of.
    bytes_told,
    /// Page headers that the disk was asked for, to find out where to divide row groups.
    header_told,
    /// How often a local file was opened.
    files_opened,
    /// How often a reader asked whether the local file that it reads is still the same.
    asked_if_intact,
    /// Columns that the planner wanted to know more about than their size.
    columns_asked_about,
    /// Row groups whose rest was passed over, because the filter takes no value that its dictionary has.
    ruled_out_by_filter,
    /// How often a filter was asked for entries of a dictionary instead of rows.
    entries_asked,
    /// How often a whole dictionary was compared with the keys of a cut.
    dictionary_matched,
    /// Tiles whose rows were looked up in the other side of a join.
    keys_asked,
    /// Reads that made several segments of a row group.
    divided,
    /// Tiles with fewer rows than were looked at, since none of the others is wanted.
    stretches,
    /// Parts of a mapped file that were taken out of the mapping, as nobody reads them any more.
    dropped,
    /// Row groups that were handed out as how often each entry of the dictionaries comes.
    counted_by_entry,
    /// Dictionaries that were decompressed before anybody knew whether the rows have to be read.
    dictionary_first,
    /// Footers that a thread had read before their turn.
    footer_read_early,
    /// And those of which nothing but the dictionary was read, since the keeper had all that is in it.
    known_by_entry,
    /// Row groups in a store of which only the pages that the page index leaves were chosen.
    fetched_in_part,
    /// Those that had to be fetched whole after that, because a page isn't what the index says. And parts of row groups
    /// in local files that were read on without the index, for the same reason.
    index_contradicted,
};

var counts: [std.enums.values(What).len]std.atomic.Value(usize) = @splat(.init(0));

pub inline fn add(what: What) void {
    addMany(what, 1);
}

pub inline fn addMany(what: What, n: usize) void {
    if (builtin.is_test) _ = counts[@backingInt(what)].fetchAdd(n, .monotonic);
}

/// How many since this was last asked.
pub fn take(what: What) usize {
    comptime std.debug.assert(builtin.is_test);
    return counts[@backingInt(what)].swap(0, .monotonic);
}
