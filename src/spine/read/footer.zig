//! What a query keeps of a footer: the entries of the columns it reads, as the file spells them. One takes about an
//! eighth of what it does parsed, and those of all other columns take nothing.
//!
//! Every entry is parsed and checked once all the same, a row group at a time: a file that can't be trusted is refused
//! as a whole, whatever the query reads of it.
const std = @import("std");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const writers = @import("../../core/parquet/writer_statistics.zig");
const A = std.mem.Allocator;

pub const Group = struct {
    rows: i64,
    /// Of all columns, before compression.
    bytes: i64,
    /// One after another, by column.
    entries: []const u8,
};

/// The row groups of one file, and what else is needed to read their entries.
pub const Kept = struct {
    groups: []const Group,
    /// The columns whose entries are kept, ascending.
    columns: []const u32,
    created_by: ?[]const u8,
    column_orders: ?[]const i16,

    /// Read `bytes`, a footer without its trailer. What stays comes from `a`, also the copies of entries, so `bytes`
    /// may go. A row group is parsed in memory from `brief`, which gets all of it back.
    pub fn read(a: A, brief: A, bytes: []const u8, columns: []const u32) !Kept {
        var file_arena: std.heap.ArenaAllocator = .init(brief);
        defer file_arena.deinit();
        const file = file_arena.allocator();
        var group_arena: std.heap.ArenaAllocator = .init(brief);
        defer group_arena.deinit();

        var meta: schema.FileMetaData = .{
            .version = 0,
            .schema = .empty,
            .num_rows = 0,
            .created_by = null,
            .row_groups = .empty,
        };
        var pass: Pass = .{ .a = a, .arena = &group_arena, .columns = columns };
        var reader: thrift.Reader = .init(bytes);
        reader.readStructBegin();
        // Lists that come before the schema, which writers don't do, have to wait for it.
        var early: std.ArrayList(usize) = .empty;
        while (meta.readFields(file, &reader) catch |err| return damaged(err)) {
            if (meta.schema.items.len == 0) {
                try early.append(file, reader.pos);
                reader.skip(.List) catch |err| return damaged(err);
            } else {
                if (pass.leaves == null) pass.leaves = try leavesOf(file, &meta);
                try pass.list(&reader);
            }
        }
        if (meta.encrypted) return error.EncryptedFile;
        if (pass.leaves == null) pass.leaves = try leavesOf(file, &meta);
        for (early.items) |at| {
            reader.pos = at;
            try pass.list(&reader);
        }
        return .{
            .groups = pass.groups.items,
            .columns = columns,
            .created_by = if (meta.created_by) |by| try a.dupe(u8, by) else null,
            .column_orders = if (meta.column_orders) |orders| try a.dupe(i16, orders.items) else null,
        };
    }

    /// Row group `n` as a footer parsed whole has it, but for the columns that weren't kept: those have no
    /// `meta_data`. `meta` is the file's schema with its index, settled or not. All of it comes from `a`, or borrows
    /// from what is kept.
    pub fn group(k: Kept, a: A, meta: *const schema.FileMetaData, n: usize) !schema.RowGroup {
        const kept = k.groups[n];
        const own = meta.asStored();
        const leaves = own.leaf_index.?.leaves.items;
        const all = try a.alloc(schema.ColumnChunk, leaves.len);
        @memset(all, .{ .file_path = null, .file_offset = 0, .meta_data = null });
        var reader: thrift.Reader = .init(kept.entries);
        for (k.columns) |id| {
            const chunk = &all[id];
            schema.ColumnChunk.readInto(a, &reader, chunk) catch |err| return damaged(err);
            const cm = if (chunk.meta_data) |*cm| cm else continue;
            const leaf = leaves[id];
            // Checked when it was kept: it says the same, or may be left out.
            cm.path_in_schema = .fromOwnedSlice(@constCast(leaf.path));
            cm.writer_stats = writers.policy(k.created_by, cm.type, .{ .element = own.schema.items[leaf.element] });
        }
        var rg: schema.RowGroup = .{
            .columns = .fromOwnedSlice(all),
            .total_byte_size = kept.bytes,
            .num_rows = kept.rows,
        };
        // Passed before; this drops an unusable page index again.
        var rows: i64 = 0;
        try metadata.checkRowGroupFields(&rg, &rows);
        return rg;
    }
};

const Pass = struct {
    a: A,
    arena: *std.heap.ArenaAllocator,
    columns: []const u32,
    leaves: ?metadata.LeafPaths = null,
    groups: std.ArrayList(Group) = .empty,
    rows: i64 = 0,

    fn list(p: *Pass, reader: *thrift.Reader) !void {
        const count = schema.FileMetaData.rowGroupCount(reader) catch |err| return damaged(err);
        // Each takes a byte at least.
        if (count > reader.remaining()) return error.BadMetadata;
        try p.groups.ensureTotalCapacityPrecise(p.a, p.groups.items.len + count);
        for (0..count) |_| {
            _ = p.arena.reset(.retain_capacity);
            p.groups.appendAssumeCapacity(try p.one(reader));
        }
    }

    fn one(p: *Pass, reader: *thrift.Reader) !Group {
        const brief = p.arena.allocator();
        var entries: std.ArrayList([]const u8) = .empty;
        var rg = schema.RowGroup.readNoting(brief, reader, &entries) catch |err| return damaged(err);
        try metadata.checkReadable(&rg);
        try metadata.checkRowGroupFields(&rg, &p.rows);
        try p.leaves.?.reconcile(brief, &rg);
        const wanted = try brief.alloc([]const u8, p.columns.len);
        for (wanted, p.columns) |*to, id| {
            if (id >= entries.items.len) return error.BadColumn;
            to.* = entries.items[id];
        }
        return .{ .rows = rg.num_rows, .bytes = rg.total_byte_size, .entries = try std.mem.concat(p.a, u8, wanted) };
    }
};

fn leavesOf(a: A, meta: *const schema.FileMetaData) !metadata.LeafPaths {
    try metadata.checkFileFields(meta);
    return .init(a, meta.schema.items);
}

fn damaged(err: anyerror) error{ OutOfMemory, BadMetadata } {
    return if (err == error.OutOfMemory) error.OutOfMemory else error.BadMetadata;
}

const t = std.testing;

/// The footer of a file's bytes, without its trailer. Null if there is none to speak of.
fn footerOf(bytes: []const u8) ?[]const u8 {
    if (bytes.len < 12) return null;
    const n = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    return if (n > bytes.len - 12) null else bytes[bytes.len - 8 - n ..][0..n];
}

fn expectSame(a: A, footer: []const u8, wanted: enum { all, even, none }) !bool {
    const whole = metadata.openFooter(a, footer) catch |err| {
        const got = Kept.read(a, t.allocator, footer, &.{});
        if (err == error.OutOfMemory) return err;
        try t.expectError(err, got);
        return false;
    };
    var ids: std.ArrayList(u32) = .empty;
    for (0..metadata.leafCount(&whole)) |id| {
        if (wanted == .all or wanted == .even and id % 2 == 0) try ids.append(a, @intCast(id));
    }
    // A copy that goes at once: nothing kept may point into it.
    const brief = try t.allocator.dupe(u8, footer);
    const kept = Kept.read(a, t.allocator, brief, ids.items) catch |err| {
        t.allocator.free(brief);
        return err;
    };
    @memset(brief, 0xaa);
    t.allocator.free(brief);

    try t.expectEqual(whole.row_groups.items.len, kept.groups.len);
    try t.expectEqualDeep(whole.created_by, kept.created_by);
    try t.expectEqualDeep(if (whole.column_orders) |o| @as(?[]const i16, o.items) else null, kept.column_orders);
    for (whole.row_groups.items, 0..) |want, n| {
        const got = try kept.group(a, &whole, n);
        try t.expectEqual(want.num_rows, got.num_rows);
        try t.expectEqual(want.total_byte_size, got.total_byte_size);
        try t.expectEqual(want.columns.items.len, got.columns.items.len);
        for (want.columns.items, got.columns.items, 0..) |*x, *y, id| {
            if (std.mem.indexOfScalar(u32, ids.items, @intCast(id)) == null) {
                try t.expect(y.meta_data == null);
                continue;
            }
            // Spelled again they are the same, and so is what isn't written.
            var one: thrift.Writer = .init(a);
            var two: thrift.Writer = .init(a);
            try x.write(&one);
            try y.write(&two);
            try t.expectEqualSlices(u8, one.bytes(), two.bytes());
            if (x.meta_data) |cm| try t.expectEqual(cm.writer_stats, y.meta_data.?.writer_stats);
        }
    }
    return true;
}

test "spine read: what is kept of a footer says the same as all of it, and refuses the same files" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var dir = try std.Io.Dir.cwd().openDir(t.io, "ci/fixtures/parquet", .{ .iterate = true });
    defer dir.close(t.io);
    var files = dir.iterate();
    var same: usize = 0;
    while (try files.next(t.io)) |entry| {
        if (!std.mem.endsWith(u8, entry.name, ".parquet")) continue;
        errdefer std.debug.print("{s}\n", .{entry.name});
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}", .{entry.name});
        const footer = footerOf(@import("../../local_fs.zig").readFile(a, path) catch continue) orelse continue;
        var good = true;
        inline for (.{ .all, .even, .none }) |wanted| good = try expectSame(a, footer, wanted) and good;
        same += @intFromBool(good);
    }
    try t.expect(same > 100);
}

test "spine read: a damaged footer is refused with the columns nobody reads" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/decimal_int96_page_index.parquet");
    const good = try metadata.openFooter(a, footerOf(bytes).?);
    const Harm = enum { encrypted, elsewhere, negative, path, rows, count };
    for (std.enums.values(Harm)) |harm| {
        errdefer std.debug.print("{t}\n", .{harm});
        var meta = good;
        const groups = try a.dupe(schema.RowGroup, good.row_groups.items);
        meta.row_groups = .fromOwnedSlice(groups);
        const last = &groups[groups.len - 1];
        const chunks = try a.dupe(schema.ColumnChunk, last.columns.items);
        last.columns = .fromOwnedSlice(chunks);
        const chunk = &chunks[chunks.len - 1];
        switch (harm) {
            .encrypted => {}, // the writer has no way to spell it; see below
            .elsewhere => chunk.file_path = "other.parquet",
            .negative => chunk.meta_data.?.total_compressed_size = -1,
            .path => chunk.meta_data.?.path_in_schema = chunks[0].meta_data.?.path_in_schema,
            .rows => chunk.meta_data.?.num_values += 1,
            .count => last.columns.items.len -= 1,
        }
        var out: thrift.Writer = .init(a);
        try meta.write(&out);
        var footer = try a.dupe(u8, out.bytes());
        // Field 8 of the file, a struct, before the end: a plain footer over encrypted columns.
        if (harm == .encrypted) footer = try std.mem.concat(a, u8, &.{ footer[0 .. footer.len - 1], &.{ 0x0c, 16, 0, 0 } });
        const want = if (metadata.openFooter(a, footer)) |_| return error.TestUnexpectedResult else |err| err;
        for ([_][]const u32{ &.{}, &.{0} }) |columns| try t.expectError(want, Kept.read(a, t.allocator, footer, columns));
    }
}

test "spine read: a footer cut short anywhere is refused, and gives back all it borrowed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const footer = footerOf(try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/column_order.parquet")).?;
    for (0..footer.len) |n| {
        const want = if (metadata.openFooter(a, footer[0..n])) |_| return error.TestUnexpectedResult else |err| err;
        try t.expectError(want, Kept.read(a, t.allocator, footer[0..n], &.{0}));
    }
}
