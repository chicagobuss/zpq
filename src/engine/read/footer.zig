//! What a query keeps of a footer: the entries of the columns it reads, as the file spells them. One takes about an
//! eighth of what it does parsed, and those of all other columns take nothing.
//!
//! Every entry is parsed and checked once all the same, a row group at a time: a file that can't be trusted is refused
//! as a whole, whatever the query reads of it.
const std = @import("std");
const builtin = @import("builtin");
const C = @import("../contract.zig");
const P = @import("parquet.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const meaningOf = @import("../../core/parquet/meaning.zig").meaningOf;
const writers = @import("../../core/parquet/writer_statistics.zig");
const Segment = @import("cuts.zig").Segment;
const Span = @import("snapshot.zig").Span;
const counts = @import("counts.zig");
const Diag = @import("../../core/diag.zig").Diag;
const chunkRange = @import("../../core/writer/fastpath.zig").chunkRange;
const A = std.mem.Allocator;

/// What frontends call a file whose footer can't be used, whatever it is that is the matter: `Diag.cause` says that.
pub fn invalid(diag: ?*Diag, path: []const u8, err: anyerror) anyerror {
    Diag.keepInput(diag, path, err);
    return switch (err) {
        // The first is about memory, and the others about what no reader here can do with a good file.
        error.OutOfMemory, error.EncryptedFile, error.ExternalColumnChunk, error.InvalidDecimalType, error.RowGroupOutOfRange => err,
        else => error.NotParquet,
    };
}

/// The schema at the front of a footer, checked, with its index: no row groups, and nothing that follows them. The
/// same as `like` if that is a file which spells it alike, or else copied into `a`, so `bytes` may go.
pub fn schemaOf(a: A, bytes: []const u8, like: ?*const schema.FileMetaData) !schema.FileMetaData {
    var reader: thrift.Reader = .init(bytes);
    reader.readStructBegin();
    var spelled: ?[]const u8 = null;
    var rows: i64 = 0;
    const end = while (true) {
        const at = reader;
        const field = reader.readFieldBegin() catch |err| return damaged(err);
        if (field.type == .Stop or field.id == 4 and spelled != null) break at;
        const from = reader.pos;
        if (field.id == 3 and field.type == .I64) {
            rows = reader.readZigZag(i64) catch |err| return damaged(err);
            continue;
        }
        reader.skip(field.type) catch |err| return damaged(err);
        if (field.id != 2) continue;
        // One that comes in two parts is like no other.
        spelled = if (spelled == null and field.type == .List) bytes[from..reader.pos] else "";
    };
    if (like) |other| if (spelled) |text| {
        if (text.len > 0 and std.mem.eql(u8, text, other.schema_bytes)) {
            try encryptedFirst(other, end);
            var same = other.*;
            same.num_rows = rows;
            return same;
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
        span: Span,
        keep_notes: bool,
    ) !Footer {
        return of(a, described, try Kept.read(a, brief, bytes, len, columns, span, keep_notes));
    }

    /// What stays of `kept` lives in `a` already.
    fn of(a: A, described: *const schema.FileMetaData, kept: Kept) !Footer {
        const meta = try a.create(schema.FileMetaData);
        meta.* = described.*;
        // Statistics are only as good as whoever wrote them.
        meta.version = kept.version;
        meta.created_by = kept.created_by;
        meta.original_created_by = kept.original_created_by;
        meta.known_writers = .of(kept.created_by, kept.original_created_by);
        meta.trust_unknown = kept.trusted;
        meta.column_orders = if (kept.column_orders) |orders| .fromOwnedSlice(@constCast(orders)) else null;
        return .{ .meta = meta, .kept = kept };
    }

    pub fn setTrusted(f: *Footer, trusted: bool) void {
        f.kept.trusted = trusted;
        @constCast(f.meta).trust_unknown = trusted;
    }

    /// All of it in one block of `a`, but for what `described` holds. So if there is no room, nothing was taken.
    pub fn copy(f: *const Footer, a: A, described: *const schema.FileMetaData) !Footer {
        const room = try a.alignedAlloc(u8, .of(schema.FileMetaData), @sizeOf(schema.FileMetaData) + f.kept.size());
        errdefer a.free(room);
        var fixed: std.heap.FixedBufferAllocator = .init(room);
        // Whoever gets an error reads the footer once more, which is only slower. So tests have to hear of it.
        errdefer if (builtin.is_test) @panic("a footer takes more than was counted");
        return try .of(fixed.allocator(), described, try f.kept.copy(fixed.allocator()));
    }

    pub fn has(f: *const Footer, columns: []const u32) bool {
        for (columns) |id| if (std.mem.indexOfScalar(u32, f.kept.columns, id) == null) return false;
        return true;
    }

    /// Row group `at` of the file, which has `len` bytes, as segment `n` of the source. All of it lives in `a`.
    pub fn group(f: *const Footer, a: A, at: usize, n: usize, len: usize, plan: C.ReadPlan) !P.RowGroup {
        const rg = try a.create(schema.RowGroup);
        // Without any column there is no need for a table of all that the file has.
        rg.* = if (f.kept.columns.len == 0 and plan.mode != .raw)
            try f.kept.few(a, f.meta, at, &.{})
        else
            try f.kept.group(a, f.meta, at, f.kept.columns);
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
            const some = try f.judged(a, at, n, cuts);
            if (some.judge(cuts) == .none) return null;
        }
        return try f.group(a, at, n, len, plan);
    }

    /// For whoever parses the row group once more when its turn comes: null if the cuts leave none of its rows, or else
    /// what the footer says of the cut columns and of `plan.best_first`. If an entry that the plan needs is
    /// damaged, this is an error, whichever row group it is in. `look` is `lookAhead` of the same plan and cuts.
    pub fn ahead(
        f: *const Footer,
        look: Look,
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
        if (look.table.len == 0) return .{ .n = n, .rows = try kept.count() };
        const some = try look.at(a, at, n, try a.create(schema.RowGroup));
        return if (some.judge(cuts) == .none) null else some;
    }

    pub fn lookAhead(f: *const Footer, a: A, plan: C.ReadPlan, cuts: []const C.Cut) !Look {
        return .init(a, f, if (plan.best_first) |by| @intCast(by.column.index()) else null, cuts);
    }

    /// Row group `at` with no more entries than it takes to judge it by `cuts`.
    pub fn judged(f: *const Footer, a: A, at: usize, n: usize, cuts: []const C.Cut) !Segment {
        return (try Look.init(a, f, null, cuts)).at(a, at, n, try a.create(schema.RowGroup));
    }

    /// The same few entries of one row group after another: those that `cuts` and the column `also` ask for. No table if
    /// nobody asks.
    pub const Look = struct {
        footer: *const Footer,
        columns: []const u32,
        table: []schema.ColumnChunk,

        pub fn init(a: A, f: *const Footer, also: ?u32, cuts: []const C.Cut) !Look {
            var on: std.ArrayList(u32) = .empty;
            defer on.deinit(a);
            for (f.kept.columns) |id| {
                if (also == id or cutMentions(cuts, id, 0)) try on.append(a, id);
            }
            const columns = try on.toOwnedSlice(a);
            errdefer a.free(columns);
            return .{ .footer = f, .columns = columns, .table = if (also == null and cuts.len == 0) &.{} else try Kept.table(a, f.meta) };
        }

        pub fn deinit(l: Look, a: A) void {
            a.free(l.columns);
            a.free(l.table);
        }

        /// The entries in `rg` live in `a`, and only until the next call.
        pub fn at(l: Look, a: A, group_at: usize, n: usize, rg: *schema.RowGroup) !Segment {
            const f = l.footer;
            rg.* = try f.kept.groupIn(l.table, a, f.meta, group_at, l.columns);
            return .{ .n = n, .rows = try f.kept.groups[group_at].count(), .footer = .{ .meta = f.meta, .rg = rg } };
        }
    };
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

/// What learn.zig kept of a file's footer, if an open needs no more. What this takes from `brief` is of no use after it.
pub fn known(brief: A, seen: @import("snapshot.zig").Parquet, plan: C.ReadPlan, cuts: []const C.Cut) !?Footer {
    const footer = seen.footer orelse return null;
    return if (footer.has(try wanted(brief, plan, cuts, seen.meta))) footer else null;
}

/// What an open needs of a file's footer: what learn.zig kept, or else what is read from `bytes` now.
pub fn forOpen(
    a: A,
    brief: A,
    seen: ?@import("snapshot.zig").Parquet,
    bytes: anyerror![]const u8,
    len: usize,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    trusted: bool,
) !Footer {
    const described = if (seen) |f| f.meta else blk: {
        const meta = try a.create(schema.FileMetaData);
        meta.* = try schemaOf(a, try bytes, null);
        break :blk meta;
    };
    const ids = try wanted(a, plan, cuts, described);
    if (seen) |f| if (f.footer) |footer| if (footer.kept.trusted == trusted and footer.has(ids)) return footer;
    var footer: Footer = try .read(a, brief, described, try bytes, len, ids, if (seen) |f| f.span else .all, false);
    footer.setTrusted(trusted);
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
    /// Sum of `total_uncompressed_size` across the kept columns; 0 if any kept entry lacks it.
    kept_unpacked: u64 = 0,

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
    /// The same as they are stored.
    stored: []const ?u64,
    /// Whether any chunk of each of them says that it has a Bloom filter.
    bloom: []const bool,
    /// The same for what their dictionaries take as they are stored. Null if a chunk has none.
    dictionaries: []const ?u64,
    notes: ?[]const u8 = null,
    created_by: ?[]const u8,
    original_created_by: ?[]const u8 = null,
    column_orders: ?[]const i16,
    version: i32 = 0,
    /// `C.Source.trusted`.
    trusted: bool = false,

    /// Read `bytes`, the footer of a file of `len` bytes, without its trailer. What stays comes from `a`, also the
    /// copies of entries, so `bytes` may go. A row group is parsed in memory from `brief`, which gets all of it back.
    /// Those outside of `span` are only checked.
    pub fn read(a: A, brief: A, bytes: []const u8, len: usize, columns: []const u32, span: Span, notes: bool) !Kept {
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
            .span = span,
            .unpacked = try a.alloc(?u64, columns.len),
            .stored = try a.alloc(?u64, columns.len),
            .bloom = try a.alloc(bool, columns.len),
            .dictionaries = try a.alloc(?u64, columns.len),
        };
        @memset(pass.unpacked, 0);
        @memset(pass.stored, 0);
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
        if (pass.out_of_range or (!pass.saw_list and pass.span.among(0) == null)) return error.RowGroupOutOfRange;
        return .{
            .groups = pass.groups.items,
            .columns = try a.dupe(u32, columns),
            .unpacked = pass.unpacked,
            .stored = pass.stored,
            .bloom = pass.bloom,
            .dictionaries = pass.dictionaries,
            .notes = if (notes) try @import("notes.zig").retain(a, brief, &meta) else null,
            .created_by = if (meta.created_by) |by| try a.dupe(u8, by) else null,
            .original_created_by = if (writers.originalCreatedBy(meta.key_values)) |by| try a.dupe(u8, by) else null,
            .column_orders = if (meta.column_orders) |orders| try a.dupe(i16, orders.items) else null,
            .version = meta.version,
        };
    }

    /// What `copy` takes, with room to begin each part where it has to. Both go through all fields, whatever they are.
    fn size(k: Kept) usize {
        const apart = @alignOf(Group);
        var n: usize = @alignOf(schema.FileMetaData);
        inline for (@typeInfo(Kept).@"struct".field_names) |name| switch (@TypeOf(@field(k, name))) {
            bool, i32 => {},
            ?[]const u8, ?[]const i16 => if (@field(k, name)) |list| {
                n += std.mem.sliceAsBytes(list).len + apart;
            },
            else => n += std.mem.sliceAsBytes(@field(k, name)).len + apart,
        };
        for (k.groups) |g| n += g.entries.len + g.ends.len * @sizeOf(u32) + 2 * apart;
        return n;
    }

    fn copy(k: Kept, a: A) !Kept {
        var own = k;
        inline for (@typeInfo(Kept).@"struct".field_names) |name| switch (@TypeOf(@field(k, name))) {
            bool, i32 => {},
            ?[]const u8, ?[]const i16 => if (@field(k, name)) |list| {
                @field(own, name) = try a.dupe(std.meta.Elem(@TypeOf(list)), list);
            },
            else => @field(own, name) = try a.dupe(std.meta.Elem(@TypeOf(@field(k, name))), @field(k, name)),
        };
        for (@constCast(own.groups)) |*g| {
            g.entries = try a.dupe(u8, g.entries);
            g.ends = try a.dupe(u32, g.ends);
        }
        return own;
    }

    pub fn hasBloom(k: Kept, id: u32) bool {
        const i = std.mem.indexOfScalar(u32, k.columns, id) orelse return false;
        return k.bloom[i];
    }

    /// Row group `n` as a footer parsed whole has it, but only with `columns`, some of those that were kept, ascending.
    /// The others have no `meta_data`. `meta` is the file's schema with its index, settled or not. All of it comes from
    /// `a`, or borrows from what is kept.
    pub fn group(k: Kept, a: A, meta: *const schema.FileMetaData, n: usize, columns: []const u32) !schema.RowGroup {
        return k.groupIn(try table(a, meta), a, meta, n, columns);
    }

    /// A row group's entries, none of them there yet. Of a file with many columns, making this takes far longer than
    /// parsing a few entries. So who looks at the same ones in one row group after the other makes one for all of them.
    pub fn table(a: A, meta: *const schema.FileMetaData) ![]schema.ColumnChunk {
        const all = try a.alloc(schema.ColumnChunk, meta.asStored().leaf_index.?.leaves.items.len);
        @memset(all, .{ .file_path = null, .file_offset = 0, .meta_data = null });
        return all;
    }

    /// The same as `group`, with the entries in `all`, a `table` that has had no others than these `columns`.
    pub fn groupIn(
        k: Kept,
        all: []schema.ColumnChunk,
        a: A,
        meta: *const schema.FileMetaData,
        n: usize,
        columns: []const u32,
    ) !schema.RowGroup {
        const kept = k.groups[n];
        const own = meta.asStored();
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
        // Only for ruling rows out on finite bounds. Whoever answers with a bound or asks for NaN goes by the count itself.
        if (k.trusted) if (cm.statistics) |said| if (said.nan_count == null) {
            chunk.nan_assumed = true;
        };
        const leaf = own.leaf_index.?.leaves.items[k.columns[i]];
        cm.leaf = .of(k.columns[i]);
        // Checked when it was kept: it says the same, or may be left out.
        cm.path_in_schema = .fromOwnedSlice(@constCast(leaf.path));
        cm.writer_stats = writers.policy(
            k.created_by,
            cm.type,
            .{ .element = own.schema.items[leaf.element] },
            .{
                .footer_version = k.version,
                .dictionary = writers.isDictionary(cm.*),
                .original_created_by = k.original_created_by,
            },
        );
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
    span: Span,
    unpacked: []?u64,
    stored: []?u64,
    bloom: []bool,
    dictionaries: []?u64,
    leaves: ?metadata.LeafPaths = null,
    groups: std.ArrayList(Group) = .empty,
    rows: i64 = 0,
    saw_list: bool = false,
    out_of_range: bool = false,

    fn list(p: *Pass, reader: *thrift.Reader) !void {
        p.saw_list = true;
        const count = schema.FileMetaData.rowGroupCount(reader) catch |err| return damaged(err);
        // Each takes a byte at least.
        if (count > reader.remaining()) return error.BadMetadata;
        const range = p.span.among(count);
        if (range == null) p.out_of_range = true;
        const first, const end = range orelse .{ 0, 0 };
        try p.groups.ensureTotalCapacityPrecise(p.a, p.groups.items.len + (end - first));
        for (0..count) |at| {
            // To keep its blocks it would make one of them, and nobody would hear that the limit had no room for that.
            _ = p.arena.reset(.free_all);
            if (try p.one(reader, at >= first and at < end)) |group| p.groups.appendAssumeCapacity(group);
        }
    }

    /// What is kept or added up of a wanted column's entry.
    const Entry = struct {
        text: []const u8,
        /// Null if it has no `meta_data`.
        said: ?struct { unpacked: ?u64, stored: ?u64, dictionary: ?u64, bloom: bool, inside: bool },

        fn of(text: []const u8, chunk: *const schema.ColumnChunk, len: usize) Entry {
            const cm = if (chunk.meta_data) |*cm| cm else return .{ .text = text, .said = null };
            const dictionary: ?i64 = if (cm.dictionary_page_offset) |from| cm.data_page_offset -| from else null;
            return .{ .text = text, .said = .{
                .unpacked = std.math.cast(u64, cm.total_uncompressed_size),
                .stored = std.math.cast(u64, cm.total_compressed_size),
                .dictionary = std.math.cast(u64, dictionary orelse -1),
                .bloom = cm.bloom_filter_offset != null,
                .inside = chunkRange(cm, len) != null,
            } };
        }
    };

    fn one(p: *Pass, reader: *thrift.Reader, belongs: bool) !?Group {
        const brief = p.arena.allocator();
        const entries = try brief.alloc(Entry, p.columns.len);
        const start = reader.*;
        const rows, const bytes = p.usual(reader, entries) orelse whole: {
            reader.* = start;
            break :whole try p.any(reader, entries);
        };
        if (!belongs) return null;
        const parts = try brief.alloc([]const u8, entries.len);
        const ends = try p.a.alloc(u32, entries.len);
        var end: usize = 0;
        var sound = true;
        var kept_unpacked: ?u64 = 0;
        for (entries, parts, ends, 0..) |entry, *part, *at, i| {
            const unpacked, const stored, const dictionaries = .{ &p.unpacked[i], &p.stored[i], &p.dictionaries[i] };
            part.* = entry.text;
            end += entry.text.len;
            at.* = std.math.cast(u32, end) orelse return error.BadMetadata;
            const said = entry.said orelse {
                sound = false;
                kept_unpacked = null;
                unpacked.* = null;
                stored.* = null;
                dictionaries.* = null;
                continue;
            };
            kept_unpacked = both(kept_unpacked, said.unpacked);
            unpacked.* = both(unpacked.*, said.unpacked);
            stored.* = both(stored.*, said.stored);
            dictionaries.* = both(dictionaries.*, said.dictionary);
            if (!said.inside) sound = false;
            if (said.bloom) p.bloom[i] = true;
        }
        const kept = try std.mem.concat(p.a, u8, parts);
        return .{ .rows = rows, .bytes = bytes, .entries = kept, .ends = ends, .sound = sound, .kept_unpacked = kept_unpacked orelse 0 };
    }

    /// The next row group's rows and bytes, with the entries of the wanted columns: parsed whole, then checked.
    fn any(p: *Pass, reader: *thrift.Reader, entries: []Entry) !struct { i64, i64 } {
        const brief = p.arena.allocator();
        var texts: std.ArrayList([]const u8) = .empty;
        var rg = schema.RowGroup.readNoting(brief, reader, &texts) catch |err| return damaged(err);
        try metadata.checkReadable(&rg);
        try metadata.checkRowGroupFields(&rg, &p.rows);
        try p.leaves.?.reconcile(brief, &rg);
        for (entries, p.columns) |*entry, id| {
            if (id >= texts.items.len) return error.BadColumn;
            entry.* = .of(texts.items[id], &rg.columns.items[id], p.len);
        }
        return .{ rg.num_rows, rg.total_byte_size };
    }

    /// The same for a row group as writers spell them, one entry after another in the same little room: parsed whole,
    /// those of a hundred columns take more than 100 KiB, which the system has to clear each time. Null if anything
    /// about it is unusual. Then `any` has to say what is the matter, if it is something.
    fn usual(p: *Pass, reader: *thrift.Reader, entries: []Entry) ?struct { i64, i64 } {
        const leaves = &p.leaves.?;
        const before = reader.last_field_id;
        reader.last_field_id = 0;
        var room: [2048]u8 = undefined;
        var chunk: schema.ColumnChunk = undefined;
        var listed = false;
        var bytes: i64 = 0;
        var rows: i64 = 0;
        // What all columns have that aren't repeated: as many values as the row group has rows, which comes later.
        var values: ?i64 = null;
        var found: usize = 0;
        reader.readStructBegin();
        while (true) {
            const field = reader.readFieldBegin() catch return null;
            switch (field.type) {
                .Stop => break,
                .List => {
                    if (field.id != 1 or listed) {
                        if (field.id <= 3) return null;
                        reader.skip(field.type) catch return null;
                        continue;
                    }
                    listed = true;
                    const header = reader.readByte() catch return null;
                    var size: usize = header >> 4;
                    if (size == 0xF) size = reader.readVarInt(usize) catch return null;
                    if (size != leaves.ends.items.len) return null;
                    for (0..size) |i| {
                        const at = reader.pos;
                        var fixed: std.heap.FixedBufferAllocator = .init(&room);
                        schema.ColumnChunk.readInto(fixed.allocator(), reader, &chunk) catch return null;
                        // By itself it is checked like a row group that has no other.
                        var alone: schema.RowGroup = .{
                            .columns = .fromOwnedSlice((&chunk)[0..1]),
                            .total_byte_size = 0,
                            .num_rows = 0,
                        };
                        var none: i64 = 0;
                        metadata.checkReadable(&alone) catch return null;
                        metadata.checkRowGroupFields(&alone, &none) catch return null;
                        if (chunk.meta_data) |*cm| {
                            if (!leaves.repeated.items[i]) {
                                if (cm.num_values != values orelse cm.num_values) return null;
                                values = cm.num_values;
                            }
                            const first = if (i == 0) 0 else leaves.ends.items[i - 1];
                            const path = leaves.names.items[first..leaves.ends.items[i]];
                            if (cm.type != leaves.types.items[i]) return null;
                            if (!schema.pathEql(cm.path_in_schema.items, path)) return null;
                        }
                        if (found < entries.len and p.columns[found] == i) {
                            entries[found] = .of(reader.data[at..reader.pos], &chunk, p.len);
                            found += 1;
                        }
                    }
                },
                else => switch (field.id) {
                    1 => return null,
                    2 => bytes = reader.readZigZag(i64) catch return null,
                    3 => rows = reader.readZigZag(i64) catch return null,
                    else => reader.skip(field.type) catch return null,
                },
            }
        }
        if (!listed and leaves.ends.items.len > 0 or found < entries.len or rows != values orelse rows) return null;
        // What it adds up is only taken over if it is right.
        var sum = p.rows;
        var fields: schema.RowGroup = .{ .columns = .empty, .total_byte_size = bytes, .num_rows = rows };
        metadata.checkRowGroupFields(&fields, &sum) catch return null;
        p.rows = sum;
        reader.last_field_id = before;
        return .{ rows, bytes };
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
        const got = Kept.read(a, t.allocator, footer, 1 << 40, &.{}, .all, false);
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
    const kept = Kept.read(a, t.allocator, brief, 1 << 40, ids.items, .all, false) catch |err| {
        t.allocator.free(brief);
        return err;
    };
    @memset(brief, 0xaa);
    t.allocator.free(brief);

    try t.expectEqual(whole.row_groups.items.len, kept.groups.len);
    try t.expectEqualDeep(whole.created_by, kept.created_by);
    try t.expectEqualDeep(whole.original_created_by, kept.original_created_by);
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

test "engine read: what is kept of a footer says the same as all of it, and refuses the same files" {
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

/// The first row group of `footer` in both ways, and whether the short one took it.
fn expectBothSame(a: A, footer: []const u8) !bool {
    var reader: thrift.Reader = .init(footer);
    reader.readStructBegin();
    var meta = empty;
    if (!(meta.readFields(a, &reader) catch return false) or meta.schema.items.len == 0) return false;
    const leaves = leavesOf(a, &meta) catch return false;
    if ((schema.FileMetaData.rowGroupCount(&reader) catch return false) == 0) return false;
    const ids = try a.alloc(u32, leaves.ends.items.len);
    for (ids, 0..) |*id, i| id.* = @intCast(i);
    var arena: std.heap.ArenaAllocator = .init(a);
    var p: [2]Pass = undefined;
    for (&p) |*one| one.* = .{
        .span = .all,
        .a = a,
        .arena = &arena,
        .len = 1 << 40,
        .columns = ids,
        .unpacked = &.{},
        .stored = &.{},
        .bloom = &.{},
        .dictionaries = &.{},
        .leaves = leaves,
    };
    const entries: [2][]Pass.Entry = .{ try a.alloc(Pass.Entry, ids.len), try a.alloc(Pass.Entry, ids.len) };
    var whole = reader;
    const short = p[0].usual(&reader, entries[0]) orelse return false;
    // What is unusual may be right or not. But what isn't has to be right, and to say the same.
    try t.expectEqual(short, try p[1].any(&whole, entries[1]));
    try t.expectEqualDeep(entries[1], entries[0]);
    try t.expectEqual(whole.pos, reader.pos);
    try t.expectEqual(whole.last_field_id, reader.last_field_id);
    try t.expectEqual(p[1].rows, p[0].rows);
    return true;
}

test "engine read: the short way through a row group takes nothing that the long one refuses, and says the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var dir = try std.Io.Dir.cwd().openDir(t.io, "ci/fixtures/parquet", .{ .iterate = true });
    defer dir.close(t.io);
    var files = dir.iterate();
    var taken: usize = 0;
    var asked: usize = 0;
    var damaged_and_taken: usize = 0;
    var prng: std.Random.DefaultPrng = .init(7);
    while (try files.next(t.io)) |entry| {
        if (!std.mem.endsWith(u8, entry.name, ".parquet")) continue;
        defer _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const bytes = try dir.readFileAlloc(t.io, entry.name, a, .limited(64 << 20));
        const footer = footerOf(bytes) catch continue;
        errdefer std.debug.print("{s}\n", .{entry.name});
        asked += 1;
        taken += @intFromBool(try expectBothSame(a, footer));
        if (footer.len > 8 << 10) continue;
        const other = try a.dupe(u8, footer);
        for (0..200) |_| {
            const at = prng.random().uintLessThan(usize, footer.len);
            other[at] ^= @as(u8, 1) << prng.random().int(u3);
            defer other[at] = footer[at];
            var brief: std.heap.ArenaAllocator = .init(t.allocator);
            defer brief.deinit();
            damaged_and_taken += @intFromBool(try expectBothSame(brief.allocator(), other));
        }
    }
    // Nearly all files are usual ones.
    try t.expect(asked > 20 and taken > asked * 3 / 4);
    try t.expect(damaged_and_taken > 0);
}

test "engine read: a damaged footer is refused with the columns nobody reads" {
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
            try t.expectError(want, Kept.read(a, t.allocator, footer, 1 << 40, columns, .all, false));
        }
    }
}

test "engine read: a footer cut short anywhere is refused, and gives back all it borrowed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/column_order.parquet");
    const footer = try footerOf(bytes);
    for (0..footer.len) |n| {
        const want = if (metadata.openFooter(a, footer[0..n])) |_| return error.TestUnexpectedResult else |err| err;
        try t.expectError(want, Kept.read(a, t.allocator, footer[0..n], 1 << 40, &.{0}, .all, false));
    }
}

test "engine read: Span supports whole row-group ranges and rejects out-of-range footers" {
    try t.expect((Span{ .start = 0, .end = 0, .of = null }).sound());
    try t.expect((Span{ .start = 2, .end = 5, .of = null }).sound());
    try t.expect(!(Span{ .start = 3, .end = 2, .of = null }).sound());
    try t.expect(!(Span{ .start = 0, .end = 2, .of = 1 }).sound());
    try t.expect(!(Span{ .start = 0, .end = 0, .of = 0 }).sound());
    try t.expectEqual([2]usize{ 2, 5 }, (Span{ .start = 2, .end = 5, .of = null }).among(8).?);
    try t.expectEqual([2]usize{ 8, 8 }, (Span{ .start = 8, .end = 8, .of = null }).among(8).?);
    try t.expectEqual(null, (Span{ .start = 0, .end = 9, .of = null }).among(8));
    try t.expectEqual(null, (Span{ .start = 9, .end = 9, .of = null }).among(8));
    try t.expectEqual([2]usize{ 0, 0 }, (Span{ .start = 0, .end = 0, .of = null }).among(0).?);
    try t.expectEqual(null, (Span{ .start = 0, .end = 1, .of = null }).among(0));
    try t.expectEqual([2]usize{ 0, 0 }, (Span{ .start = 0, .end = 1, .of = 1 }).among(0).?);
    try t.expectEqual([2]usize{ 2, 6 }, (Span{ .start = 1, .end = 3, .of = 4 }).among(8).?);

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/full_match.parquet");
    const good = try metadata.openFooter(a, try footerOf(bytes));

    // A 0-row-group footer, encoded both with an empty row_groups list and with field 4 omitted entirely.
    var empty_meta = good;
    empty_meta.row_groups = .empty;
    empty_meta.num_rows = 0;
    var empty_tw: thrift.Writer = .init(a);
    try empty_meta.write(&empty_tw);
    const empty_list_footer = try a.dupe(u8, empty_tw.bytes());

    var omitted_tw: thrift.Writer = .init(a);
    omitted_tw.writeStructBegin();
    try omitted_tw.writeFieldI32(1, empty_meta.version);
    try omitted_tw.writeFieldListBegin(2, .Struct, empty_meta.schema.items.len);
    for (empty_meta.schema.items) |*se| try se.write(&omitted_tw);
    try omitted_tw.writeFieldI64(3, 0);
    try omitted_tw.writeStructEnd();
    const omitted_footer = try a.dupe(u8, omitted_tw.bytes());

    for ([_][]const u8{ empty_list_footer, omitted_footer }) |footer| {
        const empty_span: Span = .{ .start = 0, .end = 0, .of = null };
        const whole = try Kept.read(a, t.allocator, footer, 1 << 40, &.{0}, empty_span, false);
        try t.expectEqual(@as(usize, 0), whole.groups.len);
        const frac = try Kept.read(a, t.allocator, footer, 1 << 40, &.{0}, .{ .start = 0, .end = 1, .of = 1 }, false);
        try t.expectEqual(@as(usize, 0), frac.groups.len);
        for (0..2) |start| {
            const span: Span = .{ .start = @intCast(start), .end = 1, .of = null };
            try t.expectError(error.RowGroupOutOfRange, Kept.read(a, t.allocator, footer, 1 << 40, &.{0}, span, false));
        }
    }

    // `invalid` preserves RowGroupOutOfRange instead of rewriting it to NotParquet, and records the input path.
    var diag: Diag = .{};
    try t.expectEqual(error.RowGroupOutOfRange, invalid(&diag, "f.parquet", error.RowGroupOutOfRange));
    try t.expectEqualStrings("f.parquet", diag.input.?);
    try t.expectEqual(error.RowGroupOutOfRange, diag.cause.?);

    // Footer damage is still reported even when the requested span is past the end.
    var bad_meta = good;
    const bad_groups = try a.dupe(schema.RowGroup, good.row_groups.items);
    bad_meta.row_groups = .fromOwnedSlice(bad_groups);
    const bad_chunks = try a.dupe(schema.ColumnChunk, bad_groups[bad_groups.len - 1].columns.items);
    bad_groups[bad_groups.len - 1].columns = .fromOwnedSlice(bad_chunks);
    bad_chunks[bad_chunks.len - 1].meta_data.?.total_compressed_size = -1;
    var bad_tw: thrift.Writer = .init(a);
    try bad_meta.write(&bad_tw);
    const want_bad = if (metadata.openFooter(a, bad_tw.bytes())) |_| return error.TestUnexpectedResult else |err| err;
    const too_far: Span = .{ .start = 0, .end = 99, .of = null };
    try t.expectError(want_bad, Kept.read(a, t.allocator, bad_tw.bytes(), 1 << 40, &.{0}, too_far, false));
}
