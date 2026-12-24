//! Row groups that are passed over because their floating-point values were looked through for a NaN.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const query = @import("../query.zig");
const parquet = @import("../output/parquet.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const thrift = @import("../../core/thrift.zig");
const tools = @import("footer_tools.zig");
const counts = @import("counts.zig");

const Bits = @FieldType(@import("../../core/types.zig").Meaning, "float");
const Codec = schema.CompressionCodec;
const each = 1000;
/// The values of three row groups: low ones, low ones with a NaN at the end, and high ones. Every third is NULL if any
/// may be. With few different ones they are in a dictionary.
fn value(n: usize, few: bool) f64 {
    if (n == 2 * each - 1) return -std.math.nan(f64);
    const low: f64 = @floatFromInt(if (few) n % 7 else n % each);
    return if (n < 2 * each) low else low + 5000;
}

fn write(a: std.mem.Allocator, bits: Bits, nullable: bool, few: bool, codec: Codec, counted: bool) ![]const u8 {
    const field: C.Field = .{ .name = "d", .meaning = .{ .float = bits }, .nullable = nullable };
    const made = try parquet.ParquetSink.init(a, &.{field}, null);
    made.options = .{ .codec = codec, .cuts = .{ .rows = each } };
    const sink = made.sink();
    for (0..3) |group| {
        var values: [each]f64 = undefined;
        var valid: [(each + 63) / 64]u64 = @splat(0);
        for (&values, group * each..) |*one, n| one.* = value(n, few);
        for (0..each) |i| valid[i / 64] |= @as(u64, @intFromBool(i % 3 != 1)) << @intCast(i % 64);
        const column: C.Column = .{ .data = .{ .double = &values }, .valid = if (nullable) &valid else &.{} };
        try sink.write(sink.ctx, .{ .tile = .{ .len = each, .columns = &.{column} } });
    }
    try sink.commit(sink.ctx);
    // Most writers don't count them.
    var meta = try metadata.open(a, made.committed);
    try t.expectEqual(3, meta.row_groups.items.len);
    if (!counted) for (meta.row_groups.items) |*rg| {
        rg.columns.items[0].meta_data.?.statistics.?.nan_count = null;
    };
    return tools.refooted(a, made.committed, "", &meta);
}

/// Give the file at `path` these `bytes`. Asking it for high values has to fail as reading everything does: its first row
/// group has low ones and some damage, which isn't to be passed over as free of NaN.
fn expectDamageSeen(a: std.mem.Allocator, dir: std.Io.Dir, path: []const u8, bytes: []const u8) !void {
    try dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE d > 2000", .{path});
    var errs: [2]?anyerror = @splat(null);
    for (&errs, [_]bool{ false, true }) |*err, all| {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .scan_all = all }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = q.run(t.allocator, sink.sink()) catch |e| {
            err.* = e;
        };
    }
    try t.expect(errs[1] != null);
    try t.expectEqual(errs[1], errs[0]);
}

test "spine read: values that aren't all there are no proof that none is a NaN" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    for ([_]enum { footer, page, codes, last_code }{ .footer, .page, .codes, .last_code }) |short| {
        errdefer std.debug.print("{t}\n", .{short});
        const coded = short == .codes or short == .last_code;
        const bytes = try a.dupe(u8, try write(a, .f64, false, coded, .UNCOMPRESSED, false));
        var meta = try metadata.open(a, bytes);
        const rg = &meta.row_groups.items[0];
        const chunk = &rg.columns.items[0];
        const cm = &chunk.meta_data.?;
        inline for (.{ "offset_index_offset", "offset_index_length", "column_index_offset", "column_index_length" }) |name| {
            @field(chunk, name) = null;
        }
        // Without it nobody looks at the dictionary alone.
        cm.encoding_stats = null;
        const page = bytes[@intCast(cm.data_page_offset)..];
        var in: thrift.Reader = .init(page);
        var header: schema.PageHeader = try .read(&in);
        switch (short) {
            // The footer says one row more than there are, and then the page says so too.
            .footer, .page => {
                meta.num_rows += 1;
                rg.num_rows += 1;
                cm.num_values += 1;
                if (short == .page) {
                    if (header.data_page_header) |*h| h.num_values += 1;
                    if (header.data_page_header_v2) |*h| {
                        h.num_values += 1;
                        h.num_rows += 1;
                    }
                }
            },
            // The last byte of the codes is missing.
            .codes => {
                header.compressed_page_size -= 1;
                header.uncompressed_page_size -= 1;
                cm.total_compressed_size -= 1;
                cm.total_uncompressed_size -= 1;
            },
            // Seven values take three bits, so there is a code too many.
            .last_code => {
                try t.expectEqual(3, page[in.pos]);
                page[in.pos + 3] = 0xff;
            },
        }
        var out: thrift.Writer = .init(a);
        try header.write(&out);
        try t.expectEqual(in.pos, out.bytes().len);
        @memcpy(page[0..in.pos], out.bytes());
        try expectDamageSeen(a, tmp.dir, path, try tools.refooted(a, bytes, "", &meta));
    }
}

test "spine read: a row group is passed over once it is seen that no NaN is in it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    const Case = struct { where: []const u8, spared: u64 };
    const cases = [_]Case{
        // The NaN is above every number, so it stays with its row group.
        .{ .where = "d > 2000", .spared = 1 },
        .{ .where = "d >= 2000 AND d IS NOT NULL", .spared = 1 },
        .{ .where = "d > 9000", .spared = 2 },
        // Here the footer is enough.
        .{ .where = "d < -1", .spared = 0 },
        .{ .where = "d < 2000", .spared = 0 },
        .{ .where = "d > -1", .spared = 0 },
    };
    for ([_]Bits{ .f64, .f32 }) |bits| for ([_]bool{ false, true }) |nullable| for ([_]bool{ false, true }) |few| {
        for ([_]Codec{ .UNCOMPRESSED, .SNAPPY }) |codec| for ([_]bool{ false, true }) |counted| {
            const bytes = try write(a, bits, nullable, few, codec, counted);
            try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
            for (cases) |case| {
                const how = .{ bits, nullable, few, codec, counted, case.where };
                errdefer std.debug.print("{t} nullable {} few {} {t} counted {}: {s}\n", how);
                var rows: [2]u64 = undefined;
                for (&rows, [_]bool{ false, true }) |*n, all| {
                    var q: query.Query = undefined;
                    const select = "SELECT count(*) AS n, sum(d) AS s FROM '{s}' WHERE {s}";
                    const sql = try std.fmt.allocPrint(a, select, .{ path, case.where });
                    try q.init(t.allocator, sql, .{ .workers = 2, .scan_all = all }, null, null);
                    defer q.deinit();
                    var out: std.Io.Writer.Allocating = .init(a);
                    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
                    _ = counts.take(.ruled_out_by_nan);
                    const scanned = (try q.runInto(t.allocator, sink.sink(), true)).summary.rows_scanned;
                    n.* = std.hash.Wyhash.hash(0, out.written());
                    const looks = !all and !counted and codec == .UNCOMPRESSED;
                    const spared: u64 = if (looks) case.spared else 0;
                    try t.expectEqual(spared, counts.take(.ruled_out_by_nan));
                    // Nobody goes through their rows after that.
                    try t.expect(scanned <= (3 - spared) * each);
                }
                try t.expectEqual(rows[1], rows[0]);
            }
        };
    };
}
