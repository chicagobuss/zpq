//! What a query keeps of a footer: the entries of the columns it reads, as the file spells them. One takes about an
//! eighth of what it does parsed, and those of all other columns take nothing.
//!
//! Every entry is parsed and checked once all the same, a row group at a time: a file that can't be trusted is refused
//! as a whole, whatever the query reads of it.
const std = @import("std");
const C = @import("../contract.zig");
const P = @import("parquet.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const meaningOf = @import("../../core/parquet/meaning.zig").meaningOf;
const writers = @import("../../core/parquet/writer_statistics.zig");
const Segment = @import("cuts.zig").Segment;
const counts = @import("counts.zig");
const Diag = @import("../../core/diag.zig").Diag;
const chunkRange = @import("../../core/writer/fastpath.zig").chunkRange;
const A = std.mem.Allocator;

/// What frontends call a file whose footer can't be used, whatever it is that is the matter: `Diag.cause` says that.
pub fn invalid(diag: ?*Diag, path: []const u8, err: anyerror) anyerror {
    Diag.keepInput(diag, path, err);
    return switch (err) {
        // The first is about memory, and the others about what no reader here can do with a good file.
        error.OutOfMemory, error.EncryptedFile, error.ExternalColumnChunk, error.InvalidDecimalType => err,
        else => error.NotParquet,
    };
}

/// The schema at the front of a footer, checked, with its index: no row groups, and nothing that follows them. The
/// same as `like` if that is a file which spells it alike, or else copied into `a`, so `bytes` may go.
pub fn schemaOf(a: A, bytes: []const u8, like: ?*const schema.FileMetaData) !schema.FileMetaData {
    var reader: thrift.Reader = .init(bytes);
    reader.readStructBegin();
    var spelled: ?[]const u8 = null;
    const end = while (true) {
        const at = reader;
        const field = reader.readFieldBegin() catch |err| return damaged(err);
        if (field.type == .Stop or field.id == 4 and spelled != null) break at;
        const from = reader.pos;
        reader.skip(field.type) catch |err| return damaged(err);
        if (field.id != 2) continue;
        // One that comes in two parts is like no other.
        spelled = if (spelled == null and field.type == .List) bytes[from..reader.pos] else "";
    };
    if (like) |other| if (spelled) |text| {
        if (text.len > 0 and std.mem.eql(u8, text, other.schema_bytes)) {
            try encryptedFirst(other, end);
            return other.*;
        }
    };
    // What is parsed points into its text, which ends here.
    var own: thrift.Reader = .init(try std.mem.concat(a, u8, &.{ bytes[0..end.pos], &.{0} }));
    own.readStructBegin();
    var meta = empty;
    while (meta.readFields(a, &own) catch |err| return damaged(err)) own.skip(.List) catch |err| return damaged(err);
    if (meta.encrypted) return error.EncryptedFile;
    try metadata.checkFileFields(&meta);
    try meta.indexLeaves(a);
    try encryptedFirst(&meta, end);
    return meta;
}

/// That a file is encrypted is said before anything about its types. It comes behind the row groups, too far to look for
/// it always, and `Kept.read` does see it. But a query that uses a type we can't handle doesn't get that far.
fn encryptedFirst(meta: *const schema.FileMetaData, rest: thrift.Reader) !void {
    var leaves: schema.LeafIterator = .init(meta.schema.items);
    while (leaves.next()) |leaf| {
        if (leaf.max_rep > 0 or meaningOf(leaf.element) == null) break;
    } else return;
    var reader = rest;
    while (true) {
        const field = reader.readFieldBegin() catch |err| return damaged(err);
        if (field.type == .Stop) return;
        if (field.id == 8 or field.id == 9) return error.EncryptedFile;
        reader.skip(field.type) catch |err| return damaged(err);
    }
}

const empty: schema.FileMetaData = .{
    .version = 0,
    .schema = .empty,
    .num_rows = 0,
    .created_by = null,
    .row_groups = .empty,
};

/// A file's schema and what is kept of its row groups: all that a reader has of the file's footer.
pub const Footer = struct {
    /// Its schema, settled with those of the other files. It has no row groups.
    meta: *const schema.FileMetaData,
    kept: Kept,

    /// `bytes` and `len` as for `Kept.read`. `described` is the file's schema.
    pub fn read(
        a: A,
        brief: A,
        described: *const schema.FileMetaData,
        bytes: []const u8,
        len: usize,
        columns: []const u32,
    ) !Footer {
        const kept: Kept = try .read(a, brief, bytes, len, columns);
        const meta = try a.create(schema.FileMetaData);
        meta.* = described.*;
        // Statistics are only as good as whoever wrote them.
        meta.created_by = kept.created_by;
        meta.column_orders = if (kept.column_orders) |orders| .fromOwnedSlice(@constCast(orders)) else null;
        return .{ .meta = meta, .kept = kept };
    }

    pub fn has(f: *const Footer, columns: []const u32) bool {
        for (columns) |id| if (std.mem.indexOfScalar(u32, f.kept.columns, id) == null) return false;
        return true;
    }

    /// Row group `at` of the file, which has `len` bytes, as segment `n` of the source. All of it lives in `a`.
    pub fn group(f: *const Footer, a: A, at: usize, n: usize, len: usize, plan: C.ReadPlan) !P.RowGroup {
        const rg = try a.create(schema.RowGroup);
        rg.* = try f.kept.group(a, f.meta, at, f.kept.columns);
        return .init(a, f.meta, n, rg, len, plan);
    }

    /// The same, or null if the footer says that the cuts leave none of its rows. That takes only the entries of the
    /// columns that have cuts, and the others aren't looked at.
    pub fn groupLeft(
        f: *const Footer,
        a: A,
        at: usize,
        n: usize,
        len: usize,
        plan: C.ReadPlan,
        cuts: []const C.Cut,
    ) !?P.RowGroup {
        if (cuts.len > 0) {
            const some = try f.judged(a, at, n, null, cuts);
            if (some.judge(cuts) == .none) return null;
        }
        return try f.group(a, at, n, len, plan);
    }

    /// For whoever parses the row group once more when its turn comes: null if the cuts leave none of its rows, or else
    /// what the footer says of the cut columns and of `plan.best_first`. If an entry that the plan needs is
    /// damaged, this is an error, whichever row group it is in.
    pub fn ahead(
        f: *const Footer,
        a: A,
        at: usize,
        n: usize,
        len: usize,
        plan: C.ReadPlan,
        cuts: []const C.Cut,
    ) !?Segment {
        const kept = f.kept.groups[at];
        if (!kept.sound or plan.mode == .raw) {
            const g = try f.groupLeft(a, at, n, len, plan, cuts) orelse return null;
            return g.segment;
        }
        const also: ?u32 = if (plan.best_first) |by| @intCast(by.column.index()) else null;
        if (also == null and cuts.len == 0) return .{ .n = n, .rows = try kept.count() };
        const some = try f.judged(a, at, n, also, cuts);
        return if (some.judge(cuts) == .none) null else some;
    }

    /// Row group `at` with no more entries than it takes to judge it by `cuts`, and to look at column `also`.
    pub fn judged(f: *const Footer, a: A, at: usize, n: usize, also: ?u32, cuts: []const C.Cut) !Segment {
        var on: std.ArrayList(u32) = .empty;
        for (f.kept.columns) |id| {
            if (also == id or cutMentions(cuts, id, 0)) try on.append(a, id);
        }
        const rg = try a.create(schema.RowGroup);
        rg.* = try f.kept.group(a, f.meta, at, on.items);
        return .{ .n = n, .rows = try f.kept.groups[at].count(), .footer = .{ .meta = f.meta, .rg = rg } };
    }
};

fn cutMentions(cuts: []const C.Cut, id: u32, depth: usize) bool {
    if (depth > 16) return false;
    for (cuts) |cut| switch (cut) {
        .column => |c| if (c.id.index() == id) return true,
        .any => |branches| for (branches) |br| if (cutMentions(br, id, depth + 1)) return true,
        .positions, .keys_of, .scalar_cmp => {},
    };
    return false;
}

fn markWanted(cuts: []const C.Cut, need: []bool, depth: usize) void {
    if (depth > 16) return;
    for (cuts) |cut| switch (cut) {
        .column => |c| if (c.id.index() < need.len) {
            need[c.id.index()] = true;
        },
        .any => |branches| for (branches) |br| markWanted(br, need, depth + 1),
        .positions, .keys_of, .scalar_cmp => {},
    };
}

/// What an open needs of a file's footer: what learn.zig kept, or else what is read from `bytes` now.
pub fn forOpen(
    a: A,
    brief: A,
    seen: ?@import("snapshot.zig").File,
    bytes: anyerror![]const u8,
    len: usize,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    trusted: bool,
) !Footer {
    const described = if (seen) |f| f.meta.? else blk: {
        const meta = try a.create(schema.FileMetaData);
        meta.* = try schemaOf(a, try bytes, null);
        break :blk meta;
    };
    const ids = try wanted(a, plan, cuts, described);
    if (seen) |f| if (f.footer) |footer| if (footer.has(ids)) return footer;
    var footer: Footer = try .read(a, brief, described, try bytes, len, ids);
    footer.kept.trusted = trusted;
    return footer;
}

/// The columns whose footer entries a read asks for, ascending.
pub fn wanted(a: A, plan: C.ReadPlan, cuts: []const C.Cut, meta: *const schema.FileMetaData) ![]const u32 {
    const need = try a.alloc(bool, metadata.leafCount(meta));
    @memset(need, false);
    for (plan.columns) |slot| {
        const id = (slot.physical() orelse continue).id;
        if (id.index() >= need.len) return error.BadColumn;
        need[id.index()] = true;
    }
    if (plan.best_first) |by| {
        if (by.column.index() < need.len) need[by.column.index()] = true;
    }
    for ([_][]const C.Cut{ cuts, plan.cuts }) |list| markWanted(list, need, 0);
    var ids: std.ArrayList(u32) = .empty;
    for (need, 0..) |one, id| if (one) try ids.append(a, @intCast(id));
    return ids.items;
}

pub const Group = struct {
    rows: i64,
    /// Of all columns, before compression.
    bytes: i64,
    /// One after another, by column.
    entries: []const u8,
    /// Where each of them ends.
    ends: []const u32,
    /// All of them say where their chunk is, and it is inside the file.
    sound: bool,

    pub fn count(g: Group) error{BadMetadata}!usize {
        return std.math.cast(usize, g.rows) orelse error.BadMetadata;
    }

    fn with(g: Group, chunks: []schema.ColumnChunk) !schema.RowGroup {
        var rg: schema.RowGroup = .{
            .columns = .fromOwnedSlice(chunks),
            .total_byte_size = g.bytes,
            .num_rows = g.rows,
        };
        // Passed before; this drops an unusable page index again.
        var rows: i64 = 0;
        try metadata.checkRowGroupFields(&rg, &rows);
        return rg;
    }
};

/// The row groups of one file, and what else is needed to read their entries.
pub const Kept = struct {
    groups: []const Group,
    /// The columns whose entries are kept, ascending.
    columns: []const u32,
    /// What the chunks of each of them take without compression, all together. Null if an entry doesn't say.
    unpacked: []const ?u64,
    /// Whether any chunk of each of them says that it has a Bloom filter.
    bloom: []const bool,
    /// The same for what their dictionaries take as they are stored. Null if a chunk has none.
    dictionaries: []const ?u64,
    created_by: ?[]const u8,
    column_orders: ?[]const i16,
    /// `C.Source.trusted`.
    trusted: bool = false,

    /// Read `bytes`, the footer of a file of `len` bytes, without its trailer. What stays comes from `a`, also the
    /// copies of entries, so `bytes` may go. A row group is parsed in memory from `brief`, which gets all of it back.
    pub fn read(a: A, brief: A, bytes: []const u8, len: usize, columns: []const u32) !Kept {
        var file_arena: std.heap.ArenaAllocator = .init(brief);
        defer file_arena.deinit();
        const file = file_arena.allocator();
        var group_arena: std.heap.ArenaAllocator = .init(brief);
        defer group_arena.deinit();

        var meta = empty;
        var pass: Pass = .{
            .a = a,
            .arena = &group_arena,
            .len = len,
            .columns = columns,
            .unpacked = try a.alloc(?u64, columns.len),
            .bloom = try a.alloc(bool, columns.len),
            .dictionaries = try a.alloc(?u64, columns.len),
        };
        @memset(pass.unpacked, 0);
        @memset(pass.bloom, false);
        @memset(pass.dictionaries, 0);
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
            .columns = try a.dupe(u32, columns),
            .unpacked = pass.unpacked,
            .bloom = pass.bloom,
            .dictionaries = pass.dictionaries,
            .created_by = if (meta.created_by) |by| try a.dupe(u8, by) else null,
            .column_orders = if (meta.column_orders) |orders| try a.dupe(i16, orders.items) else null,
        };
    }

    pub fn hasBloom(k: Kept, id: u32) bool {
        const i = std.mem.indexOfScalar(u32, k.columns, id) orelse return false;
        return k.bloom[i];
    }

    /// Row group `n` as a footer parsed whole has it, but only with `columns`, some of those that were kept, ascending.
    /// The others have no `meta_data`. `meta` is the file's schema with its index, settled or not. All of it comes from
    /// `a`, or borrows from what is kept.
    pub fn group(k: Kept, a: A, meta: *const schema.FileMetaData, n: usize, columns: []const u32) !schema.RowGroup {
        const kept = k.groups[n];
        const own = meta.asStored();
        const all = try a.alloc(schema.ColumnChunk, own.leaf_index.?.leaves.items.len);
        @memset(all, .{ .file_path = null, .file_offset = 0, .meta_data = null });
        var left = columns;
        for (k.columns, 0..) |id, i| {
            if (left.len == 0) break;
            if (left[0] != id) continue;
            left = left[1..];
            try k.entry(a, &own, n, i, &all[id]);
        }
        return kept.with(all);
    }

    /// Row group `n` with `columns` alone, one after another whatever their ids are: a file may have thousands of
    /// others, and many row groups. All of them were kept, ascending.
    pub fn few(k: Kept, a: A, meta: *const schema.FileMetaData, n: usize, columns: []const u32) !schema.RowGroup {
        const own = meta.asStored();
        const chunks = try a.alloc(schema.ColumnChunk, columns.len);
        for (columns, chunks) |id, *chunk| {
            try k.entry(a, &own, n, std.mem.indexOfScalar(u32, k.columns, id) orelse return error.BadColumn, chunk);
        }
        return k.groups[n].with(chunks);
    }

    /// Parse the entry of the kept column `i` in row group `n`.
    fn entry(k: Kept, a: A, own: *const schema.FileMetaData, n: usize, i: usize, chunk: *schema.ColumnChunk) !void {
        const kept = k.groups[n];
        counts.add(.footer_entries);
        var reader: thrift.Reader = .init(kept.entries[if (i == 0) 0 else kept.ends[i - 1]..kept.ends[i]]);
        schema.ColumnChunk.readInto(a, &reader, chunk) catch |err| return damaged(err);
        const cm = if (chunk.meta_data) |*cm| cm else return;
        // Only for ruling rows out. Whoever answers with a bound goes by the count itself.
        if (k.trusted) if (cm.statistics) |said| if (said.nan_count == null) {
            chunk.nan_free = true;
        };
        const leaf = own.leaf_index.?.leaves.items[k.columns[i]];
        // Checked when it was kept: it says the same, or may be left out.
        cm.path_in_schema = .fromOwnedSlice(@constCast(leaf.path));
        cm.writer_stats = writers.policy(k.created_by, cm.type, .{ .element = own.schema.items[leaf.element] });
    }
};

/// Null as soon as one of them isn't known.
pub fn both(sum: ?u64, more: ?u64) ?u64 {
    return (sum orelse return null) +| (more orelse return null);
}

const Pass = struct {
    a: A,
    arena: *std.heap.ArenaAllocator,
    len: usize,
    columns: []const u32,
    unpacked: []?u64,
    bloom: []bool,
    dictionaries: []?u64,
    leaves: ?metadata.LeafPaths = null,
    groups: std.ArrayList(Group) = .empty,
    rows: i64 = 0,

    fn list(p: *Pass, reader: *thrift.Reader) !void {
        const count = schema.FileMetaData.rowGroupCount(reader) catch |err| return damaged(err);
        // Each takes a byte at least.
        if (count > reader.remaining()) return error.BadMetadata;
        try p.groups.ensureTotalCapacityPrecise(p.a, p.groups.items.len + count);
        for (0..count) |_| {
            // To keep its blocks it would make one of them, and nobody would hear that the limit had no room for that.
            _ = p.arena.reset(.free_all);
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
        const parts = try brief.alloc([]const u8, p.columns.len);
        const ends = try p.a.alloc(u32, p.columns.len);
        var end: usize = 0;
        var sound = true;
        for (parts, ends, p.columns, p.unpacked, p.bloom, p.dictionaries) |*to, *at, id, *unpacked, *has_bloom, *dictionaries| {
            if (id >= entries.items.len) return error.BadColumn;
            to.* = entries.items[id];
            end += to.len;
            at.* = std.math.cast(u32, end) orelse return error.BadMetadata;
            const cm = if (rg.columns.items[id].meta_data) |*cm| cm else {
                sound = false;
                unpacked.* = null;
                dictionaries.* = null;
                continue;
            };
            unpacked.* = both(unpacked.*, std.math.cast(u64, cm.total_uncompressed_size));
            const dictionary: ?i64 = if (cm.dictionary_page_offset) |from| cm.data_page_offset -| from else null;
            dictionaries.* = both(dictionaries.*, std.math.cast(u64, dictionary orelse -1));
            if (chunkRange(cm, p.len) == null) sound = false;
            if (cm.bloom_filter_offset != null) has_bloom.* = true;
        }
        return .{
            .rows = rg.num_rows,
            .bytes = rg.total_byte_size,
            .entries = try std.mem.concat(p.a, u8, parts),
            .ends = ends,
            .sound = sound,
        };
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

const footerOf = metadata.footerOf;

fn expectSame(a: A, footer: []const u8, which: enum { all, even, none }) !bool {
    const whole = metadata.openFooter(a, footer) catch |err| {
        const got = Kept.read(a, t.allocator, footer, 1 << 40, &.{});
        if (err == error.OutOfMemory) return err;
        try t.expectError(err, got);
        return false;
    };
    var ids: std.ArrayList(u32) = .empty;
    for (0..metadata.leafCount(&whole)) |id| {
        if (which == .all or which == .even and id % 2 == 0) try ids.append(a, @intCast(id));
    }
    // A copy that goes at once: nothing kept may point into it.
    const brief = try t.allocator.dupe(u8, footer);
    const kept = Kept.read(a, t.allocator, brief, 1 << 40, ids.items) catch |err| {
        t.allocator.free(brief);
        return err;
    };
    @memset(brief, 0xaa);
    t.allocator.free(brief);

    try t.expectEqual(whole.row_groups.items.len, kept.groups.len);
    try t.expectEqualDeep(whole.created_by, kept.created_by);
    try t.expectEqualDeep(if (whole.column_orders) |o| @as(?[]const i16, o.items) else null, kept.column_orders);
    for (whole.row_groups.items, 0..) |want, n| {
        const got = try kept.group(a, &whole, n, ids.items);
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
        const footer = footerOf(@import("../../local_fs.zig").readFile(a, path) catch continue) catch continue;
        var good = true;
        inline for (.{ .all, .even, .none }) |which| good = try expectSame(a, footer, which) and good;
        same += @intFromBool(good);
    }
    try t.expect(same > 100);
}

test "spine read: a damaged footer is refused with the columns nobody reads" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/decimal_int96_page_index.parquet");
    const good = try metadata.openFooter(a, try footerOf(bytes));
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
        const secret: []const u8 = &.{ 0x0c, 16, 0, 0 };
        if (harm == .encrypted) footer = try std.mem.concat(a, u8, &.{ footer[0 .. footer.len - 1], secret });
        const want = if (metadata.openFooter(a, footer)) |_| return error.TestUnexpectedResult else |err| err;
        for ([_][]const u32{ &.{}, &.{0} }) |columns| {
            try t.expectError(want, Kept.read(a, t.allocator, footer, 1 << 40, columns));
        }
    }
}

test "spine read: a footer cut short anywhere is refused, and gives back all it borrowed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/column_order.parquet");
    const footer = try footerOf(bytes);
    for (0..footer.len) |n| {
        const want = if (metadata.openFooter(a, footer[0..n])) |_| return error.TestUnexpectedResult else |err| err;
        try t.expectError(want, Kept.read(a, t.allocator, footer[0..n], 1 << 40, &.{0}));
    }
}
