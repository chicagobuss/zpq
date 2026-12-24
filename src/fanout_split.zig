//! Fractional row-group shares and the measured width policy shared by both request forms.
const std = @import("std");
const A = std.mem.Allocator;

/// Fractional runs cover each input independently of the worker's actual footer count.
pub const Run = struct { input: usize, start: u64, end: u64, of: u64 };
pub const Split = struct { runs: []const Run };

/// Cuts the inputs' row groups into at most `workers` contiguous parts of near-equal weight, none of them empty. `counts`
/// holds each input's row groups, spread evenly over its weight; without `weights` every row group weighs the same.
pub fn split(a: A, counts: []const u64, weights: ?[]const u64, workers: usize) ![]const Split {
    if (workers == 0 or counts.len == 0) return error.NoWorkersOrInputs;
    if (weights) |w| if (w.len != counts.len) return error.InvalidCounts;
    const total = try totalOf(counts, 1);
    const weight = if (weights) |w| try totalOf(w, 1) else total;
    const n: usize = @intCast(@min(workers, total));
    const out = try a.alloc(Split, n);
    var input: usize = 0;
    var file_base: u64 = 0;
    // The file the next cut falls in, with the row groups and the weight before it.
    var at: struct { input: usize = 0, units: u64 = 0, weight: u64 = 0 } = .{};
    var pos: u64 = 0;
    for (out, 1..) |*part, k| {
        const target: u64 = @intCast(@as(u128, k) * weight / n);
        const hi = while (true) {
            const units = @max(1, counts[at.input]);
            const heavy = if (weights) |w| @max(1, w[at.input]) else units;
            const into = target - at.weight;
            if (into <= heavy) break at.units + @as(u64, @intCast((@as(u128, into) * units + heavy / 2) / heavy));
            at = .{ .input = at.input + 1, .units = at.units + units, .weight = at.weight + heavy };
        };
        // One row group at least for this part, and for each part after it.
        const end_pos = std.math.clamp(hi, pos + 1, total - (n - k));
        var runs: std.ArrayList(Run) = .empty;
        while (pos < end_pos) {
            const units = @max(1, counts[input]);
            const file_end = file_base + units;
            if (pos >= file_end) {
                file_base = file_end;
                input += 1;
                continue;
            }
            const end = @min(end_pos, file_end);
            try runs.append(a, .{ .input = input, .start = pos - file_base, .end = end - file_base, .of = units });
            pos = end;
        }
        part.* = .{ .runs = try runs.toOwnedSlice(a) };
    }
    return out;
}

/// The sum of `values`, each counted as at least `least`.
pub fn totalOf(values: []const u64, least: u64) !u64 {
    var total: u64 = 0;
    for (values) |v| total = try std.math.add(u64, total, @max(least, v));
    return total;
}

/// What a worker reads before another is worth its cost. Each spends about a tenth of a second opening files and
/// draining its last requests: shares this size cost a tenth more worker time in all than far larger ones, and shares
/// of half this size a fifth more. A Lambda sandbox also slows down after a burst of reading
/// (docs/lambda_capabilities.md), which a share this size mostly stays within.
const worker_bytes: u64 = 128 << 20;
/// A query too small to fill `few_workers` at `worker_bytes` is still answered sooner by them, until they read so
/// little that the fixed tenth of a second is most of their time.
pub const few_workers: usize = 32;
const few_worker_bytes: u64 = 16 << 20;
/// Opening a file costs a round trip, one of several in flight: a worker could have read about this much instead.
pub const file_bytes: u64 = 256 << 10;
/// Stands in for what a query reads of one row group when no footer has been read: a few of the columns of a 128 MiB
/// row group. It only ever adds workers.
const unread_row_group_bytes: u64 = 8 << 20;

/// How many workers read `bytes` when the caller names no number. More than `concurrency` would queue for one another,
/// and a worker's second piece costs its fixed time again.
pub fn width(bytes: u64, concurrency: usize) usize {
    const few = @min(few_workers, bytes / few_worker_bytes);
    return @intCast(@max(1, few, @min(concurrency, bytes / worker_bytes)));
}

/// `width` for inputs whose footers nobody has read: `row_groups` of them, or as many as there are files.
pub fn unreadWidth(row_groups: u64, concurrency: usize) usize {
    return @max(few_workers, width(row_groups *| unread_row_group_bytes, concurrency));
}

pub const Order = struct { name: []const u8, desc: bool };

pub fn orderKeys(a: A, order_by: ?[]const u8) ![]const Order {
    var orders: std.ArrayList(Order) = .empty;
    if (order_by) |raw| {
        var start: usize = 0;
        var quoted = false;
        for (raw, 0..) |ch, i| {
            if (ch == '"') quoted = !quoted;
            if ((ch == ',' and !quoted) or i == raw.len - 1) {
                const end = if (ch == ',') i else i + 1;
                var item = std.mem.trim(u8, raw[start..end], " \t\r\n");
                var desc = false;
                if (std.mem.lastIndexOfScalar(u8, item, ' ')) |space| {
                    const suffix = std.mem.trim(u8, item[space + 1 ..], " \t");
                    if (std.ascii.eqlIgnoreCase(suffix, "asc") or std.ascii.eqlIgnoreCase(suffix, "desc")) {
                        desc = std.ascii.eqlIgnoreCase(suffix, "desc");
                        item = std.mem.trim(u8, item[0..space], " \t");
                    }
                }
                if (item.len >= 2 and item[0] == '"' and item[item.len - 1] == '"') item = item[1 .. item.len - 1];
                if (item.len == 0) return error.InvalidOrderBy;
                try orders.append(a, .{ .name = item, .desc = desc });
                start = i + 1;
            }
        }
        if (quoted) return error.InvalidOrderBy;
    }
    return orders.items;
}
