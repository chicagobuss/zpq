const json_string = @import("json_string.zig");
const std = @import("std");
const membership = @import("../core/filter/membership.zig");

/// One aggregate result as a JSON value. The CLI and Lambda responses both go through here so they escape strings and
/// spell NULL and NaN the same way.
/// `"membership":{...}`: what Bloom filter and dictionary probing read, and the row groups each ruled out beyond
/// statistics (already counted in `row_groups_pruned`).
pub fn writeMembershipJson(writer: anytype, s: membership.Stats) !void {
    try writer.print(
        "\"membership\":{{\"bloom_pruned\":{d},\"dict_pruned\":{d},\"filters\":{d},\"dictionaries\":{d},\"requests\":{d},\"bytes\":{d},\"suffix_bytes\":{d},\"bloom_stopped\":{},\"dict_stopped\":{},\"bloom_skipped_oversize\":{d},\"request_kb\":{d},\"us\":{d}}}",
        .{
            s.row_groups_bloom, s.row_groups_dict,        s.filters,              s.dictionaries,
            s.requests,         s.bytes,                  s.suffix_bytes,         s.bloom_stopped,
            s.dict_stopped,     s.bloom_skipped_oversize, s.request_bytes / 1024, s.ns / std.time.ns_per_us,
        },
    );
}

/// `s` as a quoted, escaped JSON string.
pub fn writeJsonQuoted(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    try writeJsonString(writer, s);
    try writer.writeByte('"');
}

pub const writeJsonString = json_string.writeJsonString;
pub const writeRedactedJsonString = json_string.writeRedactedJsonString;
pub const writeRedactedJsonQuoted = json_string.writeRedactedJsonQuoted;
// ============================================================
// Print path - CSV / JSONL streaming row output
// ============================================================
