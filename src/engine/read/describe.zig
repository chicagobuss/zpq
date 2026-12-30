//! Bind a name to its files: their columns and versions. What their row groups are is looked at later, once it is known
//! which columns a query reads (learn.zig).
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const Diag = @import("../../core/diag.zig").Diag;
const remote_url = @import("../../core/remote_url.zig");
const Report = remote_url.Report;
const csv = @import("../../core/csv/plan.zig");
const csv_reader = @import("csv.zig");
const csv_types = @import("../../core/csv/types.zig");
const store = @import("object.zig");
const glob = @import("glob.zig");
const Fs = @import("host.zig").Fs;
const Ahead = @import("ahead.zig").Ahead;
const Endings = @import("tail_cache.zig").Endings;
const Snapshot = @import("snapshot.zig");
const learn = @import("learn.zig");
const footer = @import("footer.zig");
const A = std.mem.Allocator;

/// If nobody said what the files are, Parquet is what begins and ends like it, and otherwise the name tells.
pub fn isCsv(path: []const u8, bytes: []const u8, input_format: Snapshot.InputFormat) bool {
    if (input_format != .auto) return input_format == .csv;
    const named = for ([_][]const u8{ ".csv", ".tsv", ".txt" }) |ending| {
        if (std.ascii.endsWithIgnoreCase(path, ending)) break true;
    } else false;
    return named and !(bytes.len >= 8 and std.mem.startsWith(u8, bytes, "PAR1") and std.mem.endsWith(u8, bytes, "PAR1"));
}

pub const MemoryFile = struct {
    /// What a query calls it. It may look like a path or an address, but it's never opened.
    name: []const u8,
    bytes: []const u8,
};

/// What a query does with its files, as far as that is known before their columns are.
pub const Use = struct {
    /// Every name in it that can be a column's. Null if it may use any column.
    names: ?[]const []const u8 = null,
    workers: usize = 1,
    /// Use them for a small file too.
    all_workers: bool = false,
    /// Somebody has set a limit for the query's memory.
    limited: bool = false,
    /// What the bytes of a CSV file are mapped from.
    csv_file: ?Fs.Mapped = null,
    /// Where it is said what is the matter with a name that has a `*`.
    report: Report = .{},
    /// The `Io` to list local glob directories when no `Transport` is passed.
    io: ?std.Io = null,
    /// For whoever has only a part of a table. By name that is asked for: which part of the file is meant, and in which
    /// version. All of any if there are none. With them each name is that of a file somebody has found, not a pattern.
    pieces: []const Piece = &.{},
    /// And what `withoutRows` said of the whole table, whose types these files have to be read as.
    settled: ?[]const u8 = null,

    /// Which columns of a CSV file it may use. Null for all.
    fn of(use: Use, a: A, first: []const []const u8) !?[]const bool {
        const names = use.names orelse return null;
        const asked = try a.alloc(bool, first.len);
        @memset(asked, false);
        // Whether the first record holds their names isn't known yet.
        for ([_]?[]const []const u8{ first, null }) |header| {
            for (asked, try csv_types.columnNames(a, header, first.len)) |*one, column| {
                // A name with a dot may be written as a path. The names have each of its parts, so also the last.
                for (names) |name| if (std.ascii.endsWithIgnoreCase(column, name) and
                    (column.len == name.len or column[column.len - name.len - 1] == '.'))
                {
                    one.* = true;
                };
            }
        }
        return asked;
    }
};

/// A part of a file.
pub const Piece = C.Piece;

/// Bind a caller-owned in-memory Parquet or CSV file to the same `Snapshot` and `local.zig` reader path.
pub fn describeMemory(arena: A, brief: A, entries: []const MemoryFile, name: []const u8, use: Use) !C.Source {
    const found = for (entries) |f| {
        if (std.mem.eql(u8, f.name, name)) break f;
    } else return error.FileNotFound;
    const paths = try arena.alloc([]const u8, 1);
    paths[0] = try arena.dupe(u8, found.name);
    // Caller-owned memory stays fixed for the query, so retries may replay it pinned.
    const versions = try arena.alloc([]const u8, 1);
    versions[0] = "memory";
    const files = try arena.alloc(Snapshot.File, 1);
    const metas = try arena.alloc(schema.FileMetaData, 1);
    const columns = try arena.alloc(Columns, 1);
    const footers = !isCsv(name, found.bytes, .auto);
    const format: Snapshot.Format = if (footers) parquet: {
        const bytes = try metadata.footerOf(found.bytes);
        metas[0] = try footer.schemaOf(arena, bytes, null);
        break :parquet .{ .parquet = .{ .meta = &metas[0], .footer_len = bytes.len } };
    } else csv: {
        var cfg: Snapshot.CsvConfig = undefined;
        columns[0] = try describeCsvBytes(arena, brief, found.bytes, .{}, use, &cfg, null);
        break :csv .{ .csv = cfg };
    };
    files[0] = .{ .format = format, .len = found.bytes.len, .whole = found.bytes };
    return finishDescribe(arena, paths[0], paths, versions, files, metas, columns, footers, false, true, use.settled, 1, null);
}

/// A Parquet file without rows, with the columns that all files of `src` settled on. So whoever has it knows the table
/// as if it had the files. Null for CSV.
pub fn withoutRows(a: A, src: C.Source) !?[]const u8 {
    var meta = switch ((Snapshot.file(src, 0) orelse return null).format) {
        .parquet => |its| its.meta.*,
        .csv => return null,
    };
    meta.num_rows = 0;
    meta.row_groups = .empty;
    meta.created_by = null;
    meta.column_orders = null;
    var writer: thrift.Writer = .init(a);
    try meta.write(&writer);
    const bytes = writer.bytes();
    const len = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(bytes.len)));
    return try std.mem.concat(a, u8, &.{ "PAR1", bytes, &len, "PAR1" });
}

fn describeCsvBytes(
    arena: A,
    brief: A,
    bytes: []const u8,
    csv_opts: csv.Options,
    use: Use,
    cfg: *Snapshot.CsvConfig,
    diag: ?*Diag,
) !Columns {
    const described = try csvFields(arena, brief, bytes, csv_opts, use, diag);
    cfg.* = described.cfg;
    const types = try arena.alloc(?[]const u8, described.fields.len);
    @memset(types, null);
    const conflicts = try arena.alloc(?C.Source.Conflict, described.fields.len);
    @memset(conflicts, null);
    return .{
        .fields = described.fields,
        .unsupported = types,
        .conflicts = conflicts,
        .may_not_fit = described.may_not_fit,
    };
}

/// The files of several names, in the order of the names, as one source. What stays comes from `arena`; all that is
/// taken from `brief` is given back. `diag` hears which of the files an error is about.
pub fn describeMany(
    transport: ?*anyopaque,
    arena: A,
    brief: A,
    endings: ?*Endings,
    inputs: []const []const u8,
    use: Use,
    diag: ?*Diag,
) !C.Source {
    if (inputs.len == 0) return error.NoFiles;
    const tr: ?*store.Transport = if (transport) |ctx| try store.Transport.of(ctx) else null;
    var fallback_io: std.Io.Threaded = .init_single_threaded;
    const io = if (tr) |t| t.io else use.io orelse fallback_io.io();
    const input_format: Snapshot.InputFormat = if (tr) |t| t.input_format else .auto;
    const csv_opts: csv.Options = if (tr) |t| t.csv else .{};
    // One remote file makes the whole list one for the reader that asks for byte ranges, whatever they come from.
    const any_remote = for (inputs) |inp| {
        if (store.isRemote(inp)) break true;
    } else false;
    if (any_remote and input_format == .csv) return error.CsvRemoteInput;
    const cloud = if (any_remote) try store.Transport.of(transport) else null;
    if (cloud) |t| try t.check(diag);
    var all_paths: std.ArrayList([]const u8) = .empty;
    var all_addrs: std.ArrayList(store.Address) = .empty;
    if (use.pieces.len != 0 and use.pieces.len != inputs.len) return error.InvalidPlan;
    var pieces: std.ArrayList(Piece) = .empty;
    defer pieces.deinit(brief);
    for (inputs, 0..) |inp, nth| {
        const piece: Piece = if (use.pieces.len > 0) use.pieces[nth] else .{ .path = inp };
        if (!piece.span.sound()) return error.InvalidPlan;
        errdefer Diag.keepInput(diag, inp, null);
        // The folder may have many files that don't match, and their names are of no use after this.
        var listing: std.heap.ArenaAllocator = .init(brief);
        defer listing.deinit();
        // A name that comes with its piece is that of one file, whatever is in it.
        const literal = use.pieces.len > 0;
        if (store.isRemote(inp)) {
            const expanded: []const store.Address = if (literal)
                &.{try store.literal(listing.allocator(), inp)}
            else
                store.expand(cloud.?, listing.allocator(), inp) catch |err| {
                    if (err == error.BadArgs) remote_url.reportUnsupportedGlob(use.report, "zpq query", inp);
                    return err;
                };
            if (expanded.len == 0) return error.NoFiles;
            for (expanded) |found| {
                const addr = try found.dupe(arena);
                try all_addrs.append(arena, addr);
                try all_paths.append(arena, addr.public);
            }
        } else {
            const expanded: []const []const u8 = if (literal)
                &.{inp}
            else
                glob.expandLocal(listing.allocator(), io, inp, use.report) catch |err| {
                    if (err == error.BadArgs) remote_url.reportUnsupportedGlob(use.report, "zpq query", inp);
                    return err;
                };
            if (expanded.len == 0) return error.NoFiles;
            for (expanded) |path| {
                if (any_remote and isCsv(path, &.{}, input_format)) return error.CsvRemoteInput;
                const own = try arena.dupe(u8, path);
                try all_paths.append(arena, own);
                try all_addrs.append(arena, .{ .public = own, .open = own });
            }
        }
        try pieces.appendNTimes(brief, piece, all_paths.items.len - pieces.items.len);
    }
    const paths = all_paths.items;
    const name = inputs[0];
    const versions = try arena.alloc([]const u8, paths.len);
    const files = try arena.alloc(Snapshot.File, paths.len);
    const metas = try arena.alloc(schema.FileMetaData, paths.len);
    const columns = try arena.alloc(Columns, paths.len);
    var file_arena: std.heap.ArenaAllocator = .init(brief);
    defer file_arena.deinit();
    var footers = true;
    const places: []Endings.Ending = if (endings == null) &.{} else try arena.alloc(Endings.Ending, paths.len);
    @memset(places, .{});
    var ahead: Ahead = .{ .brief = brief };
    defer ahead.deinit();
    if (cloud) |t| {
        const wanted = try arena.alloc(Ahead.Wanted, paths.len);
        for (wanted, all_addrs.items) |*one, addr| one.* = .{ .address = addr };
        try ahead.start(t, endings, wanted);
    }
    var exact = true;
    var warm: @import("warm.zig").Warm = .init(if (cloud == null) paths else &.{});
    defer warm.deinit();
    for (paths, files, metas, columns, 0..) |path, *kept, *meta, *own, i| {
        _ = file_arena.reset(.free_all);
        errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, path, null);
        const like: ?*const schema.FileMetaData = if (i == 0) null else switch (files[i - 1].format) {
            .parquet => |its| its.meta,
            .csv => null,
        };
        const place: ?Endings.Kept = if (endings) |all| .{ .endings = all, .ending = &places[i] } else null;
        if (cloud != null) {
            var end = (ahead.take(i) catch |err| return switch (err) {
                error.TooSmall, error.BadMagic, error.BadMetadata, error.FooterTooLarge => footer.invalid(diag, path, err),
                else => err,
            }).?;
            defer end.deinit();
            versions[i] = try arena.dupe(u8, end.version);
            if (pieces.items[i].version) |want| if (!std.mem.eql(u8, want, versions[i])) return error.SourceChanged;
            // A local file's version is what the file system says of it.
            if (store.isRemote(path) and !store.isExact(end.version)) exact = false;
            // What came before the footer is kept for as long as nobody needs the memory, and reading the footer may.
            if (endings) |all| all.keep(&places[i], end.bytes, end.start, end.footerAt());
            end.trim();
            meta.* = footer.schemaOf(arena, end.footer(), like) catch |err| return footer.invalid(diag, path, err);
            kept.* = .{
                .format = .{ .parquet = .{
                    .meta = meta,
                    .footer_len = end.footer_len,
                    .span = pieces.items[i].span,
                    .kept = place,
                } },
                .len = end.len(),
                .address = all_addrs.items[i],
            };
            continue;
        }
        const file = warm.map(path) catch |err|
            return if (err == error.EmptyFile and input_format == .csv) error.CsvEmpty else unopened(diag, path, err);
        defer file.unmap();
        versions[i] = try arena.dupe(u8, &@import("local.zig").version(file.stamp));
        if (pieces.items[i].version) |want| if (!std.mem.eql(u8, want, versions[i])) return error.SourceChanged;
        if (isCsv(path, file.bytes, input_format)) {
            footers = false;
            var its_use = use;
            its_use.csv_file = file;
            var cfg: Snapshot.CsvConfig = undefined;
            own.* = try describeCsvBytes(arena, brief, file.bytes, csv_opts, its_use, &cfg, diag);
            kept.* = .{ .format = .{ .csv = cfg }, .len = file.bytes.len };
        } else {
            const bytes = metadata.footerOf(file.bytes) catch |err| return footer.invalid(diag, path, err);
            meta.* = footer.schemaOf(arena, bytes, like) catch |err| return footer.invalid(diag, path, err);
            var its: Snapshot.Parquet = .{ .meta = meta, .footer_len = bytes.len, .span = pieces.items[i].span };
            // Opening the file again costs more than a copy, but not than one of any size.
            if (place != null and bytes.len <= 64 << 10) {
                const at = file.bytes.len - 8 - bytes.len;
                place.?.endings.keep(place.?.ending, bytes, at, at);
                its.kept = place;
            }
            kept.* = .{ .format = .{ .parquet = its }, .len = file.bytes.len };
        }
        file.intact(path) catch return error.SourceChanged;
        warm.described(i);
    }
    return finishDescribe(arena, try arena.dupe(u8, store.publicName(name)), paths, versions, files, metas, columns, footers, cloud != null, exact, use.settled, if (use.limited) 1 else use.workers, diag);
}

/// A local file that can't be opened, by the few names that frontends know. `Diag.cause` says why.
fn unopened(diag: ?*Diag, path: []const u8, err: anyerror) anyerror {
    Diag.keepInput(diag, path, err);
    return switch (err) {
        error.EmptyFile, error.OutOfMemory => err,
        error.NameTooLong => error.PathTooLong,
        else => error.OpenFailed,
    };
}

fn finishDescribe(
    arena: A,
    public_name: []const u8,
    paths: []const []const u8,
    versions: []const []const u8,
    files: []Snapshot.File,
    metas: []schema.FileMetaData,
    columns: []Columns,
    footers: bool,
    remote: bool,
    exact: bool,
    settled: ?[]const u8,
    workers: usize,
    diag: ?*Diag,
) !C.Source {
    const snapshot = try arena.create(Snapshot.Snapshot);
    snapshot.* = .{ .files = files, .workers = workers };
    var source: C.Source = .{
        .name = public_name,
        .schema = &.{},
        .paths = paths,
        .versions = versions,
        .versions_exact = exact,
        .opened = snapshot,
        .replayable = true,
        .remote = remote,
    };
    // Parquet files may each store a column their own way. A CSV file has only the types we inferred.
    if (footers) snapshot.apart = try settle(arena, metas, settled);
    for (metas, files, columns, 0..) |*meta, *kept, *own, i| switch (kept.format) {
        .parquet => {
            const same = i > 0 and files[i - 1].format == .parquet and
                meta.schema.items.ptr == metas[i - 1].schema.items.ptr;
            own.* = if (same) columns[i - 1] else try parquetColumns(arena, meta);
        },
        .csv => {},
    };
    var all = try columns[0].dupe(arena);
    for (columns[1..], columns[0 .. columns.len - 1], 1..) |next, last, i| {
        if (next.fields.ptr == last.fields.ptr) continue;
        if (all.apart(next)) |at| {
            Diag.disagree(diag, all.nameAt(at), paths[0], paths[i], .{ .schema_mismatch = .{
                .file = i,
                .first_input = "",
                .other = .of(next.nameAt(at)),
            } });
            return error.SchemaMismatch;
        }
        all.merge(next, i);
    }
    const copied = footers and for (metas, 0..) |*meta, i| {
        if (!canCopyMeta(meta) or (i > 0 and !meta.sameSchemaBytes(&metas[0]))) break false;
    } else true;
    var unsupported: std.ArrayList(C.Source.Unsupported) = .empty;
    for (all.unsupported, all.conflicts, 0..) |ty, conflict, id| if (ty) |name_in_file| {
        const reason: C.Source.Unsupported.Reason = if (copied and isRepeated(&metas[0], id)) .copy_only else .unsupported;
        try unsupported.append(arena, .{ .column = .of(id), .type = name_in_file, .reason = reason });
    } else if (conflict) |its| {
        try unsupported.append(arena, .{ .column = .of(id), .reason = .{ .mismatch = its } });
    };
    source.schema = all.fields;
    source.copies_all = copied;
    // Whoever has a part of a table can't say how large it is.
    if (footers and settled == null) {
        var rows: u64 = 0;
        for (metas) |*meta| rows +|= @intCast(@max(0, meta.num_rows));
        source.rows = rows;
    }
    source.unsupported = unsupported.items;
    source.nested = all.nested;
    var may_not_fit: std.ArrayList(C.ColumnId) = .empty;
    for (all.may_not_fit, 0..) |may_not, id| if (may_not) try may_not_fit.append(arena, .of(id));
    source.may_not_fit = may_not_fit.items;
    source.checks_presence = !footers;
    source.same_path = for (columns, 0..) |own, i| {
        if (own.same_path) |path| break .{ .file = i, .path = path };
    } else null;
    return source;
}

/// Whether a row can have several values of a column.
fn isRepeated(meta: *const schema.FileMetaData, id: usize) bool {
    var walk: schema.LeafIterator = undefined;
    const leaf = meta.leafAt(id, &walk) orelse return false;
    return leaf.max_rep > 0;
}

/// Give every column the one type its files settle on (`Use.settled` if they are only some of a query's files). Only
/// their schemas decide. Says whether the files' own types differed.
fn settle(arena: A, metas: []schema.FileMetaData, given: ?[]const u8) !bool {
    const first = &metas[0];
    const to: ?schema.FileMetaData = if (given) |bytes| try footer.schemaOf(arena, try metadata.footerOf(bytes), null) else null;
    if (to == null) for (metas[1..]) |*m| {
        if (m.schema.items.ptr != first.schema.items.ptr) break;
    } else return false;
    // That is refused later, by the name of a column.
    for (metas[1..]) |*m| if (m.schema.items.len != first.schema.items.len) return false;
    const apart = for (metas[1..]) |*m| {
        if (for (first.schema.items, m.schema.items) |*a, b| {
            var own = b;
            own.repetition_type = a.repetition_type; // whether a value can be NULL is no type
            if (!metadata.sameDeclaration(a, &own)) break true;
        } else false) break true;
    } else false;
    if (to) |*whole| if (whole.schema.items.len != first.schema.items.len) return error.SourceChanged;
    const types = if (to) |*whole| try column_types.towards(arena, metas, whole) else &.{};
    const all = try column_types.settleAs(arena, metas, types);
    if (all.ptr != metas.ptr) @memcpy(metas, all);
    return apart;
}

/// A file's columns by id: for Parquet its leaves, which is how row groups count them.
const Columns = struct {
    fields: []C.Field,
    /// The file's name for a type we can't handle; null for those we can.
    unsupported: []?[]const u8,
    /// Where files that can all be read disagree on the type.
    conflicts: []?C.Source.Conflict,
    /// Display label for a repeated column when paired with a `float_list` across files.
    list_label: []?[]const u8 = &.{},
    /// Which of them `C.Source.may_not_fit` is about.
    may_not_fit: []bool,
    nested: []const C.Source.Nested = &.{},
    /// The path of the first column that has it in common with another one.
    same_path: ?[]const u8 = null,

    /// The files' own may be shared.
    fn dupe(c: Columns, a: A) !Columns {
        return .{
            .fields = try a.dupe(C.Field, c.fields),
            .unsupported = try a.dupe(?[]const u8, c.unsupported),
            .conflicts = try a.dupe(?C.Source.Conflict, c.conflicts),
            .list_label = if (c.list_label.len > 0) try a.dupe(?[]const u8, c.list_label) else &.{},
            .may_not_fit = try a.dupe(bool, c.may_not_fit),
            .nested = nested: {
                const nested = try a.dupe(C.Source.Nested, c.nested);
                for (nested) |*one| one.optional = try a.dupe(bool, one.optional);
                break :nested nested;
            },
        };
    }

    /// Whether a column or group in `parent` has exactly this name.
    fn has(all: Columns, parent: []const []const u8, name: []const u8) bool {
        for (all.nested) |one| {
            const path = one.path;
            if (path.len > parent.len and schema.pathEql(path[0..parent.len], parent) and std.mem.eql(u8, path[parent.len], name)) return true;
        }
        if (parent.len == 0) for (all.fields) |f| if (std.mem.eql(u8, f.name, name)) return true;
        return false;
    }

    /// Whether `other` in another file is what `name` in `parent` is here. It may be in other letters, small or
    /// capital, unless something else here has just those.
    fn isSame(all: Columns, parent: []const []const u8, name: []const u8, other: []const u8) bool {
        return std.mem.eql(u8, name, other) or (std.ascii.eqlIgnoreCase(name, other) and !all.has(parent, other));
    }

    /// The single-leaf repeated nested entry for column `i`, if no other leaf shares its top-level name.
    fn soloRepeated(c: Columns, i: usize) ?C.Source.Nested {
        const hit = for (c.nested) |one| {
            if (one.column.index() == i) break if (one.repeated) one else return null;
        } else return null;
        for (c.nested) |one| {
            if (one.column.index() != i and one.path.len > 0 and hit.path.len > 0 and
                std.mem.eql(u8, one.path[0], hit.path[0])) return null;
        }
        return hit;
    }

    /// True when one side reads column `i` as `float_list` and the other stores a single-leaf repeated column under
    /// the same top-level name (e.g. `LIST(INT32)`).
    fn mixedList(all: Columns, next: Columns, i: usize) bool {
        if (i >= all.fields.len or i >= next.fields.len) return false;
        if (all.fields[i].meaning == .float_list) {
            const y = next.soloRepeated(i) orelse return false;
            return y.path.len > 0 and all.isSame(&.{}, all.fields[i].name, y.path[0]);
        }
        if (next.fields[i].meaning == .float_list) {
            const x = all.soloRepeated(i) orelse return false;
            return x.path.len > 0 and all.isSame(&.{}, x.path[0], next.fields[i].name);
        }
        return false;
    }

    /// The first column that isn't the same in `next`, or null.
    fn apart(all: Columns, next: Columns) ?usize {
        const both = @min(all.fields.len, next.fields.len);
        for (all.fields[0..both], next.fields[0..both], 0..) |f, g, i| {
            if (!all.isSame(&.{}, f.name, g.name) and !mixedList(all, next, i)) return i;
        }
        // `"a.b"` and field `b` of `a` may be labelled alike.
        var ai: usize = 0;
        var ni: usize = 0;
        while (true) {
            while (ai < all.nested.len and mixedList(all, next, all.nested[ai].column.index())) ai += 1;
            while (ni < next.nested.len and mixedList(all, next, next.nested[ni].column.index())) ni += 1;
            if (ai == all.nested.len or ni == next.nested.len) break;
            const x, const y = .{ all.nested[ai], next.nested[ni] };
            if (x.column != y.column or x.path.len != y.path.len) return @min(x.column.index(), y.column.index());
            const exact_from = @min(x.exact_from, y.exact_from);
            for (x.path, y.path, 0..) |a, b, depth| {
                const same = if (depth < exact_from) all.isSame(x.path[0..depth], a, b) else std.mem.eql(u8, a, b);
                if (!same) return x.column.index();
            }
            ai += 1;
            ni += 1;
        }
        if (ai < all.nested.len) return all.nested[ai].column.index();
        if (ni < next.nested.len) return next.nested[ni].column.index();
        return if (all.fields.len == next.fields.len) null else both;
    }

    fn nameAt(c: Columns, i: usize) []const u8 {
        return if (i < c.fields.len) c.fields[i].name else "no more columns";
    }

    fn labelAt(c: Columns, i: usize) ?[]const u8 {
        if (i < c.list_label.len) if (c.list_label[i]) |lbl| return lbl;
        return c.unsupported[i];
    }

    /// `next` is what file number `file` has. Nothing may be `apart`.
    fn merge(all: *Columns, next: Columns, file: usize) void {
        var kept: usize = 0;
        for (all.nested) |x| {
            if (mixedList(all.*, next, x.column.index())) continue;
            for (next.nested) |y| if (y.column == x.column) {
                for (@constCast(x.optional), y.optional) |*to, optional| to.* = to.* or optional;
                break;
            };
            @constCast(all.nested)[kept] = x;
            kept += 1;
        }
        all.nested = all.nested[0..kept];
        for (all.may_not_fit, next.may_not_fit) |*may_not, other| may_not.* = may_not.* or other;
        for (0..all.fields.len) |i| {
            const f, const ty, const conflict = .{ &all.fields[i], &all.unsupported[i], &all.conflicts[i] };
            const g, const other = .{ next.fields[i], next.unsupported[i] };
            const a_fl = f.meaning == .float_list;
            const b_fl = g.meaning == .float_list;
            if ((a_fl and other != null) or (ty.* != null and b_fl)) {
                if (conflict.* == null) {
                    conflict.* = .{
                        .type = f.meaning,
                        .other = file,
                        .other_type = g.meaning,
                        .first_label = if (ty.* != null) all.labelAt(i) else null,
                        .other_label = if (other != null) next.labelAt(i) else null,
                    };
                }
                if (ty.* != null and b_fl) {
                    f.name = g.name;
                    f.meaning = g.meaning;
                }
                ty.* = null;
                f.nullable = f.nullable or g.nullable;
                continue;
            }
            // That a type can't be read at all comes first, whichever file it is in.
            if (ty.* == null) ty.* = other;
            // A query that doesn't read a column whose files have no one type for it still answers.
            if (ty.* != null) {
                conflict.* = null;
            } else if (conflict.* == null and !f.meaning.eql(g.meaning)) {
                conflict.* = .{ .type = f.meaning, .other = file, .other_type = g.meaning };
            }
            f.nullable = f.nullable or g.nullable;
        }
    }
};

fn parquetColumns(a: A, meta: *const schema.FileMetaData) !Columns {
    const labels = try metadata.leafLabels(a, meta);
    var out: Columns = .{
        .fields = try a.alloc(C.Field, labels.names.len),
        .unsupported = try a.alloc(?[]const u8, labels.names.len),
        .conflicts = try a.alloc(?C.Source.Conflict, labels.names.len),
        .list_label = try a.alloc(?[]const u8, labels.names.len),
        .may_not_fit = try a.alloc(bool, labels.names.len),
    };
    @memset(out.conflicts, null);
    @memset(out.list_label, null);
    const stored = meta.stored orelse meta.schema.items;
    var nested: std.ArrayList(C.Source.Nested) = .empty;
    var leaves: schema.LeafIterator = .init(meta.schema.items);
    while (leaves.next()) |leaf| {
        const i = leaf.index;
        const top = &meta.schema.items[leaf.top];
        if (floatListOf(meta.schema.items, leaf.top, leaf)) |fl| {
            out.fields[i] = .{
                .name = try a.dupe(u8, top.name),
                .meaning = .{ .float_list = fl.elem },
                .nullable = fl.outer_opt,
            };
            out.unsupported[i] = null;
            out.may_not_fit[i] = false;
            continue;
        }
        // A repeated field has several values in a row, so its own type doesn't matter.
        const repeated = leaf.max_rep > 0;
        const meaning: ?C.Meaning = if (repeated) null else meaningOf(leaf.element);
        const label = labels.names[i] orelse try std.mem.join(a, ".", leaf.path);
        out.fields[i] = .{
            .name = try a.dupe(u8, label),
            .meaning = meaning orelse .text,
            // NULL if it or any group around it is.
            .nullable = leaf.max_def > 0,
        };
        if (labels.same_path[i] and out.same_path == null) out.same_path = out.fields[i].name;
        const own = &stored[leaves.pos - 1];
        out.may_not_fit[i] = meaning != null and (try Cast.init(own, leaf.element)).canFail(own);
        out.unsupported[i] = if (meaning == null) try nameOf(a, if (repeated) top else leaf.element) else null;
        if (repeated) {
            out.list_label[i] = if (top == leaf.element)
                out.unsupported[i]
            else
                try std.fmt.allocPrint(a, "{s}({s})", .{ out.unsupported[i].?, try nameOf(a, leaf.element) });
        }
        if (labels.nested[i]) {
            const path = try a.alloc([]const u8, leaf.path.len);
            const optional = try a.alloc(bool, path.len);
            var level: u8 = 0;
            for (path, optional, leaf.path, 0..) |*to, *may_lack, name, k| {
                to.* = try a.dupe(u8, name);
                const depth = if (k + 1 < path.len) leaves.group_levels[k][0] else leaf.max_def;
                may_lack.* = depth > level;
                level = depth;
            }
            const exact_from = for (leaves.groups[0 .. path.len - 1], 1..) |at, depth| {
                if (meta.schema.items[at].rawLogicalType() == .VARIANT) break depth;
            } else path.len;
            const nameless = if (labels.names[i] == null and !labels.same_path[i]) try metadata.quotePath(a, leaf.path) else null;
            try nested.append(a, .{ .column = .of(i), .path = path, .optional = optional, .exact_from = exact_from, .repeated = repeated, .nameless = nameless });
        }
    }
    out.nested = nested.items;
    return out;
}

const Cast = @import("cast.zig").Cast;
const canCopyMeta = @import("parquet.zig").canCopyMeta;
pub const meaningOf = @import("../../core/parquet/meaning.zig").meaningOf;
const floatListOf = @import("../../core/parquet/meaning.zig").floatListOf;

/// What the file calls a type.
fn nameOf(a: A, e: *const schema.SchemaElement) ![]const u8 {
    if (e.repetition_type == .REPEATED) return "a repeated field";
    if (e.effectiveLogicalType()) |lt| switch (lt) {
        .DECIMAL => |d| return std.fmt.allocPrint(a, "DECIMAL({d}, {d})", .{ d.precision, d.scale }),
        .INTEGER => |i| return std.fmt.allocPrint(a, "{s}INT_{d}", .{ if (i.isSigned) "" else "U", i.bitWidth }),
        .UNKNOWN => {},
        else => return @tagName(lt),
    };
    if (e.converted_type) |ct| return @tagName(ct);
    return if (e.type) |ty| @tagName(ty) else "a group with repeated fields";
}

const CsvDescribed = struct { fields: []C.Field, may_not_fit: []bool, cfg: Snapshot.CsvConfig };

fn csvFields(a: A, brief: A, bytes: []const u8, csv_opts: csv.Options, use: Use, diag: ?*Diag) !CsvDescribed {
    var failure: csv.Failure = .{};
    return csvFieldsOf(a, brief, bytes, csv_opts, use, &failure) catch |err| {
        if (diag) |d| switch (err) {
            error.OutOfMemory => {},
            else => csv.explain(d, err, &failure, &.{}, csv_opts.strict),
        };
        return err;
    };
}

/// A query has one schema, so nothing can widen a column's type while it runs: all values of the columns that it uses
/// are looked at first. What is wrong with a record is said when the file is read.
fn csvFieldsOf(
    a: A,
    brief: A,
    bytes: []const u8,
    csv_opts: csv.Options,
    use: Use,
    failure: *csv.Failure,
) !CsvDescribed {
    const head = try csv.headOf(a, bytes, csv_opts, failure);
    const nulls = try a.alloc([]const u8, csv_opts.nulls.len);
    for (nulls, csv_opts.nulls) |*dst, tok| dst.* = try a.dupe(u8, tok);
    const asked = try use.of(a, head.texts);
    const found = try csv_reader.survey(a, brief, bytes, .{
        .dialect = head.dialect,
        .nulls = nulls,
        .from = head.end,
        .columns = head.texts.len,
        .asked = asked,
        .early = head.start + csv_opts.sample_bytes,
        .file = use.csv_file,
        .workers = if (use.all_workers) use.workers else @min(use.workers, C.workersFor(null, bytes.len)),
    });
    const p = try csv.planOf(a, bytes, head, found.types, found.early, csv_opts, failure);
    // Whoever is strict has the types of a sample. A DECIMAL still gets as many digits as all of its values need.
    const sampled = if (csv_opts.strict and csv_opts.sample_bytes < bytes.len) (try csv.plan(a, bytes, csv_opts, failure)).types else p.types;
    const fields = try a.alloc(C.Field, p.names.len);
    const may_not_fit = try a.alloc(bool, fields.len);
    const types = try a.alloc(csv_types.Type, fields.len);
    for (fields, may_not_fit, types, p.names, p.types, sampled, 0..) |*f, *may_not, *own, name, whole, sample, i| {
        const same = whole.kind == sample.kind and whole.scale == sample.scale and whole.decimalInt64() == sample.decimalInt64();
        own.* = if (same and whole.kind == .decimal) whole else sample;
        f.* = .{ .name = name, .nullable = true, .meaning = csv_reader.meaningOf(own.*) };
        // A type that was found in all values holds them all, and the reader goes by nothing but its meaning. One that
        // was given or found in a sample may not hold them. Text holds whatever is UTF-8, and the survey knows if all is.
        const given = i < p.pinned.len and p.pinned[i];
        may_not.* = switch (f.meaning) {
            .binary => false,
            .text => found.types[i].kind == .binary or (!p.header and !std.unicode.utf8ValidateSlice(head.texts[i])),
            else => given or !std.meta.eql(f.meaning, csv_reader.meaningOf(whole)),
        };
    }
    const first: csv_reader.Part = .{ .start = head.start, .end = head.end, .rows = 1 };
    return .{
        .fields = fields,
        .may_not_fit = may_not_fit,
        .cfg = .{
            .dialect = p.dialect,
            .header = p.header,
            .types = types,
            .nulls = nulls,
            .pinned = p.pinned,
            .strict = csv_opts.strict,
            .parts = if (p.header)
                found.parts
            else
                try std.mem.concat(a, csv_reader.Part, &.{ &.{first}, found.parts }),
            .broken = found.broken,
            .asked = asked,
            .may_not_fit = may_not_fit,
        },
    };
}

test "engine read: CSV inference uses all nonempty values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f = (try csvFields(arena.allocator(), std.testing.allocator, "k1,k2,v\n1,2,\n,word,3\n", .{}, .{}, null)).fields;
    try std.testing.expectEqualStrings("k2", f[1].name);
    try std.testing.expect(f[0].lane() == .int and f[1].lane() == .bytes and f[2].lane() == .int and f[2].nullable);
}

test "engine read: every type that a CSV file can have means something, and a sample's holds if nobody may widen it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const t = std.testing;
    const a = arena.allocator();
    const head = "n,wide,day,at,exact,instant,no\n";
    const one = "1.5,12345678901234567890.5,2024-01-02,2024-01-02 03:04:05,2024-01-02 03:04:05.123456789,2024-01-02T03:04:05Z,\n";
    const f = (try csvFields(a, t.allocator, head ++ one ++ "-22.25,1,,2024-01-03,,,\n", .{}, .{}, null)).fields;
    for (f, [_]C.Meaning{
        .{ .decimal = .{ .precision = 4, .scale = 2 } },
        .{ .decimal = .{ .precision = 21, .scale = 1 } },
        .date,
        .{ .timestamp = .{ .unit = .micros, .utc = false } },
        .{ .timestamp = .{ .unit = .nanos, .utc = false } },
        .{ .timestamp = .{ .unit = .micros, .utc = true } },
        .text,
    }) |field, meaning| try t.expectEqual(meaning, field.meaning);

    const sample: csv.Options = .{ .strict = true, .sample_bytes = 6 };
    const more = try csvFields(a, t.allocator, "n\n1.5\n100.5\n", sample, .{}, null);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 4, .scale = 1 } }, more.fields[0].meaning);
    try t.expectEqualSlices(bool, &.{false}, more.may_not_fit);
    for ([_][]const u8{ "n\n1.5\n2.25\n", "n\n1.5\nx\n", "n\n1.5\n1e5\n" }) |bytes| {
        const less = try csvFields(a, t.allocator, bytes, sample, .{}, null);
        try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 2, .scale = 1 } }, less.fields[0].meaning);
        try t.expectEqualSlices(bool, &.{true}, less.may_not_fit);
    }
    // A later value with an offset, or with more digits than microseconds have, is a timestamp too, but no such one.
    const time = "t\n2024-01-02 03:04:05.123456";
    for ([_][2][]const u8{ .{ "", "" }, .{ "", "789" }, .{ "", "Z" }, .{ "789", "" } }, 0..) |ends, i| {
        const bytes = try std.mem.concat(a, u8, &.{ time, ends[0], time[1..], ends[1], "\n" });
        const first: csv.Options = .{ .strict = true, .sample_bytes = time.len + ends[0].len + 1 };
        const some = try csvFields(a, t.allocator, bytes, first, .{}, null);
        try t.expect(some.fields[0].meaning == .timestamp);
        try t.expectEqualSlices(bool, &.{i == 1 or i == 2}, some.may_not_fit);
    }
    const pinned: csv.Options = .{ .types = &.{.{ .column = "n", .type = .{ .kind = .decimal, .int_digits = 8, .scale = 2 } }} };
    const given = try csvFields(a, t.allocator, "k,n\n1,1.5\n", pinned, .{}, null);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 10, .scale = 2 } }, given.fields[1].meaning);
    try t.expectEqualSlices(bool, &.{ false, true }, given.cfg.pinned);
    try t.expectEqualSlices(bool, &.{ false, true }, given.may_not_fit);
    // Text is what is in UTF-8.
    const text: csv.Options = .{ .types = &.{.{ .column = "n", .type = .{ .kind = .string } }} };
    for ([_][]const u8{ "n\n1\nx\n", "n\n1\n\xff\n" }, [_]bool{ false, true }) |bytes, may_not| {
        const its = try csvFields(a, t.allocator, bytes, text, .{}, null);
        try t.expectEqual(C.Meaning.text, its.fields[0].meaning);
        try t.expectEqualSlices(bool, &.{may_not}, its.may_not_fit);
        try t.expectEqualSlices(bool, its.may_not_fit, its.cfg.may_not_fit);
    }

    var diag: Diag = .{};
    try t.expectError(error.CsvMalformed, csvFields(a, t.allocator, "a\"b,c\n", .{}, .{}, &diag));
    try t.expectEqual(1, diag.detail.csv.line);
}

test "engine read: a column of an unknown type keeps its place and says what it is" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { file: []const u8, columns: []const u8 };
    for ([_]Case{
        .{ .file = "nested_key_shape", .columns = "tags.key_value.key: MAP, tags.key_value.value: MAP, ts int, " ++
            "flag boolean, name bytes, ratio double, " },
        .{ .file = "dotted_twin", .columns = "a.b int, \"a\".\"b\" int, " },
        .{ .file = "list_int64", .columns = "id int, l.list.element: LIST, " },
        .{ .file = "mixed_int96", .columns = "h wide, g int, " },
        .{ .file = "decimal_exact", .columns = "k bytes, i int, d9 int, d18 int, d38 wide, big wide, dn int, " },
    }) |case| {
        const src = try describeMany(null, a, t.allocator, null, &.{
            try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{case.file}),
        }, .{}, null);
        var text: std.ArrayList(u8) = .empty;
        var left = src.unsupported;
        for (src.schema, 0..) |f, id| {
            if (left.len > 0 and left[0].column.index() == id) {
                try text.print(a, "{s}: {s}, ", .{ f.name, left[0].type });
                left = left[1..];
            } else try text.print(a, "{s} {t}, ", .{ f.name, f.lane() });
        }
        try t.expectEqualStrings(case.columns, text.items[0..@min(text.items.len, case.columns.len)]);
        const ids = try a.alloc(C.ColumnId, src.schema.len);
        for (ids, 0..) |*id, i| id.* = .of(i);
        try t.expect((try learn.learn(null, a, t.allocator, src, ids, null)).facts != null);
    }
}

test "engine read: a folder may hold CSV and Parquet files, whichever comes first" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    const flat = try std.Io.Dir.cwd().readFileAlloc(io, "ci/fixtures/parquet/list_int64.parquet", a, .unlimited);
    for ([_][2][]const u8{ .{ "a.csv", "b.parquet" }, .{ "b.csv", "a.parquet" } }) |names| {
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(io, .{ .sub_path = names[0], .data = "id\n1\n" });
        try tmp.dir.writeFile(io, .{ .sub_path = names[1], .data = flat });
        const all = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(io, ".", a), "*" });
        // The other columns are missing from the CSV file, which only a look at both can tell.
        try t.expectError(error.SchemaMismatch, describeMany(null, a, t.allocator, null, &.{all}, .{ .io = io }, null));
    }
}

test "engine read: a column that files have no one type for says what it is in which file" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.csv", .data = "id,v\n1,10\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.csv", .data = "id,v\n2,hello\n" });
    const glob_path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(io, ".", a), "*.csv" });
    const src = try describeMany(null, a, t.allocator, null, &.{glob_path}, .{ .io = io }, null);
    try t.expectEqual(@as(usize, 1), src.unsupported.len);
    try t.expectEqual(@as(usize, 1), src.unsupported[0].column.index());
    try t.expectEqual(C.Source.Conflict{ .type = .int64, .other = 1, .other_type = .text }, src.unsupported[0].reason.mismatch);
}

test "engine read: a type that no query can use comes before files that disagree, whichever file is first" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const kinds = [_]struct { C.Meaning, ?[]const u8 }{ .{ .int64, null }, .{ .text, null }, .{ .text, "BSON" } };
    for ([_][3]usize{ .{ 0, 1, 2 }, .{ 0, 2, 1 }, .{ 1, 0, 2 }, .{ 1, 2, 0 }, .{ 2, 0, 1 }, .{ 2, 1, 0 } }) |order| {
        var all: Columns = undefined;
        for (order, 0..) |kind, i| {
            const one: Columns = .{
                .fields = try a.dupe(C.Field, &.{.{ .name = "h", .meaning = kinds[kind][0] }}),
                .unsupported = try a.dupe(?[]const u8, &.{kinds[kind][1]}),
                .conflicts = try a.dupe(?C.Source.Conflict, &.{null}),
                .may_not_fit = try a.dupe(bool, &.{false}),
            };
            if (i == 0) all = try one.dupe(a) else all.merge(one, i);
            // Of the first two, either one can't be used or they disagree.
            if (i == 1) try t.expectEqual(order[2] == 2, all.conflicts[0] != null);
        }
        try t.expectEqualStrings("BSON", all.unsupported[0].?);
        try t.expectEqual(null, all.conflicts[0]);
    }
}

test "engine read: that a file is encrypted is said before anything about its types" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_][]const u8{ "columns", "footer", "plaintext" }) |name| {
        const file = try std.fmt.allocPrint(arena.allocator(), "ci/fixtures/parquet/format_encrypted_{s}.parquet", .{name});
        const src = describeMany(null, arena.allocator(), t.allocator, null, &.{file}, .{}, null) catch |err| {
            try t.expectEqual(error.EncryptedFile, err);
            continue;
        };
        // One whose types are all known to us is looked at in full once a query reads it.
        try t.expectEqual(0, src.unsupported.len);
        try t.expectError(error.EncryptedFile, learn.learn(null, arena.allocator(), t.allocator, src, &.{}, null));
    }
}

test "engine read: a name in other letters is the same column, unless another column has just those" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Path = []const []const u8;
    const made = struct {
        fn columns(aa: A, paths: []const Path) !Columns {
            const fields = try aa.alloc(C.Field, paths.len);
            const unsupported = try aa.alloc(?[]const u8, paths.len);
            @memset(unsupported, null);
            const conflicts = try aa.alloc(?C.Source.Conflict, paths.len);
            @memset(conflicts, null);
            const may_not_fit = try aa.alloc(bool, paths.len);
            @memset(may_not_fit, false);
            var nested: std.ArrayList(C.Source.Nested) = .empty;
            for (fields, paths, 0..) |*field, path, i| {
                field.* = .{ .name = try std.mem.join(aa, ".", path), .meaning = .int64 };
                if (path.len == 1) continue;
                const optional = try aa.alloc(bool, path.len);
                @memset(optional, false);
                try nested.append(aa, .{ .column = .of(i), .path = path, .optional = optional });
            }
            return .{ .fields = fields, .unsupported = unsupported, .conflicts = conflicts, .may_not_fit = may_not_fit, .nested = nested.items };
        }
    }.columns;
    for ([_]struct { []const Path, []const Path, ?usize }{
        .{ &.{ &.{"id"}, &.{"Airport_fee"} }, &.{ &.{"ID"}, &.{"airport_fee"} }, null },
        .{ &.{ &.{"a"}, &.{"A"} }, &.{ &.{"a"}, &.{"A"} }, null },
        .{ &.{ &.{"a"}, &.{"A"} }, &.{ &.{"A"}, &.{"a"} }, 0 },
        .{ &.{ &.{"b"}, &.{"a"}, &.{"A"} }, &.{ &.{"B"}, &.{"a"}, &.{"a"} }, 2 },
        .{ &.{ &.{"a"}, &.{"b"} }, &.{&.{"A"}}, 1 },
        .{ &.{ &.{"a"}, &.{"b"} }, &.{ &.{"b"}, &.{"a"} }, 0 },
        .{ &.{ &.{ "s", "x" }, &.{ "s", "y" } }, &.{ &.{ "S", "X" }, &.{ "S", "y" } }, null },
        .{ &.{ &.{ "s", "x" }, &.{ "s", "X" } }, &.{ &.{ "s", "X" }, &.{ "s", "x" } }, 0 },
        .{ &.{ &.{"k"}, &.{ "s", "x" }, &.{ "S", "y" } }, &.{ &.{"k"}, &.{ "S", "x" }, &.{ "s", "y" } }, 1 },
        .{ &.{ &.{ "s", "x" }, &.{"S"} }, &.{ &.{ "S", "x" }, &.{"s"} }, 1 },
        .{ &.{ &.{"k"}, &.{ "a", "b" } }, &.{ &.{"k"}, &.{"a.b"} }, 1 },
    }, 0..) |case, n| {
        errdefer std.debug.print("case {d}\n", .{n});
        var first = try made(a, case[0]);
        const next = try made(a, case[1]);
        try t.expectEqual(case[2], first.apart(next));
        if (case[2] == null) first.merge(next, 1);
    }
}

test "engine read: refused S3, Azure and local glob patterns report one plain reason without leaking SAS" {
    const t = std.testing;
    const Capture = struct {
        buf: [512]u8 = undefined,
        len: usize = 0,
        fn write(ctx: ?*anyopaque, s: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            const n = @min(s.len, self.buf.len - self.len);
            @memcpy(self.buf[self.len..][0..n], s[0..n]);
            self.len += n;
        }
        fn report(self: *@This()) Report {
            return .{ .context = self, .write = write };
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var tr: store.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    defer tr.deinit();
    const sas = "sv=2022-11-02&ss=b&srt=o&sp=r&se=2099-01-01T00:00:00Z&sig=SECRET_GLOB_SIG";
    const cases = [_][]const u8{
        "s3://b/d/**/*.parquet",
        "s3://b/d/p**.parquet",
        "az://b/d/**/*.parquet",
        "az://b/d/0**.parquet",
        "https://acct.blob.core.windows.net/ctr/d/p**.parquet?" ++ sas,
        "d*/p*.parquet",
        "d/p**.parquet",
    };
    for (cases) |pat| {
        var cap: Capture = .{};
        try t.expectError(
            error.BadArgs,
            describeMany(&tr, arena.allocator(), t.allocator, null, &.{pat}, .{ .report = cap.report() }, null),
        );
        const msg = cap.buf[0..cap.len];
        try t.expect(std.mem.indexOf(u8, msg, "only one `*` is allowed, and only in the file name") != null);
        try t.expect(std.mem.indexOf(u8, msg, "SECRET_GLOB_SIG") == null);
    }
}
