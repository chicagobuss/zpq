//! Bind a name to its files: their columns, versions and facts. The footers are kept for the reader (snapshot.zig).
const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const schema = @import("../../core/schema.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const csv = @import("../../engine/csv_write.zig");
const store = @import("object.zig");
const Snapshot = @import("snapshot.zig");
const facts = @import("facts.zig");
const parse = @import("../../core/scan/footers.zig").parseFooter;
const A = std.mem.Allocator;

pub fn isCsv(path: []const u8, input_format: Snapshot.InputFormat) bool {
    return switch (input_format) {
        .csv => true,
        .parquet => false,
        .auto => std.ascii.endsWithIgnoreCase(path, ".csv"),
    };
}

pub fn describe(transport: ?*anyopaque, arena: A, name: []const u8) !C.Source {
    return describeMany(transport, arena, &.{name});
}

pub fn describeMany(transport: ?*anyopaque, arena: A, inputs: []const []const u8) !C.Source {
    if (inputs.len == 0) return error.NoFiles;
    const io = std.Io.Threaded.global_single_threaded.io();
    const tr: ?*store.Transport = if (transport) |ctx| try store.Transport.of(ctx) else null;
    const input_format: Snapshot.InputFormat = if (tr) |t| t.input_format else .auto;
    const csv_opts: csv.Options = if (tr) |t| t.csv else .{};
    const first_remote = store.isRemote(inputs[0]);
    for (inputs[1..]) |inp| {
        if (store.isRemote(inp) != first_remote) return error.UnsupportedQuery;
    }
    const cloud = if (first_remote) try store.Transport.of(transport) else null;
    var all_paths: std.ArrayList([]const u8) = .empty;
    for (inputs) |inp| {
        const expanded = if (cloud) |t|
            try store.expand(t, arena, inp)
        else
            try @import("../../frontend.zig").expandGlob(arena, io, inp, .empty, null);
        if (expanded.len == 0) return error.NoFiles;
        try all_paths.appendSlice(arena, expanded);
    }
    const paths = all_paths.items;
    const name = inputs[0];
    const versions = try arena.alloc([]const u8, paths.len);
    const files = try arena.alloc(Snapshot.File, paths.len);
    const metas = try arena.alloc(schema.FileMetaData, paths.len);
    const columns = try arena.alloc(Columns, paths.len);
    var footers = true;
    // Small remote files are kept whole, up to this much in all: it lies outside the query's memory limit.
    var keep: usize = 1 << 20;
    for (paths, files, metas, columns, 0..) |path, *kept, *meta, *own, i| {
        if (cloud) |t| {
            const obj = try store.Object.open(t, arena, path, meta, null, keep);
            versions[i] = obj.version;
            kept.* = .{ .meta = meta, .len = obj.len, .whole = obj.whole };
            if (obj.whole) |bytes| keep -= bytes.len;
            continue;
        }
        const file = try fs.mapFile(path);
        defer file.unmap();
        versions[i] = try arena.dupe(u8, &@import("local.zig").version(file.stamp));
        kept.* = .{ .len = file.bytes.len };
        if (isCsv(path, input_format)) {
            footers = false;
            const described = try csvFields(arena, file.bytes, csv_opts);
            kept.csv = described.cfg;
            const types = try arena.alloc(?[]const u8, described.fields.len);
            @memset(types, null);
            const mismatch = try arena.alloc(bool, described.fields.len);
            @memset(mismatch, false);
            own.* = .{ .fields = described.fields, .unsupported = types, .mismatch = mismatch };
        } else {
            meta.* = try parse(arena, try footerOf(arena, file.bytes));
            kept.meta = meta;
        }
        file.intact(path) catch return error.SourceChanged;
    }
    // Parquet files may each store a column their own way. A CSV file has only the types we inferred.
    const settled = if (footers) try column_types.settle(arena, metas) else metas;
    for (settled, files, columns) |*meta, *kept, *own| if (kept.meta != null) {
        kept.meta = meta;
        own.* = try parquetColumns(arena, meta);
    };
    const all = columns[0];
    for (columns[1..]) |next| try all.merge(next);
    var unsupported: std.ArrayList(C.Source.Unsupported) = .empty;
    for (all.unsupported, all.mismatch, 0..) |ty, mm, id| if (ty) |name_in_file| {
        try unsupported.append(arena, .{
            .column = .of(id),
            .type = name_in_file,
            .reason = if (mm) .mismatch else .unsupported,
        });
    };
    const snapshot = try arena.create(Snapshot.Snapshot);
    snapshot.* = .{ .files = files };
    return .{
        .name = try arena.dupe(u8, store.publicName(name)),
        .schema = all.fields,
        .unsupported = unsupported.items,
        .paths = paths,
        .versions = versions,
        .opened = snapshot,
        // A footer can be too damaged for facts and still good for the columns a query reads.
        .facts = if (footers) facts.from(arena, settled, all.fields, all.unsupported) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        } else null,
        .replayable = true,
        .remote = cloud != null,
    };
}

/// A file's magic, footer and trailer, copied: parsed metadata points into its bytes, and the mapping goes at once.
fn footerOf(a: A, bytes: []const u8) ![]const u8 {
    if (bytes.len < 12) return bytes;
    const n = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    if (n > bytes.len - 12) return bytes; // the parse refuses it
    return std.mem.concat(a, u8, &.{ bytes[0..4], bytes[bytes.len - 8 - n ..] });
}

/// A file's columns by id: for Parquet its leaves, which is how row groups count them.
const Columns = struct {
    fields: []C.Field,
    /// The file's name for a type we can't handle; null for those we can.
    unsupported: []?[]const u8,
    /// True when `unsupported[i]` is a multi-file type conflict rather than an unsupported type.
    mismatch: []bool,

    fn merge(all: Columns, next: Columns) !void {
        if (all.fields.len != next.fields.len) return error.SchemaMismatch;
        for (all.fields, all.unsupported, all.mismatch, next.fields, next.unsupported) |*f, *ty, *mm, g, other| {
            if (!std.mem.eql(u8, f.name, g.name)) return error.SchemaMismatch;
            if (ty.* == null and other != null) {
                ty.* = other;
                mm.* = false;
            }
            // Files whose column types cannot settle into one meaning mark the column mismatched
            // so queries that do not read it still answer, and reading it refuses with SchemaMismatch.
            if (ty.* == null and !f.meaning.eql(g.meaning)) {
                ty.* = "conflicting types";
                mm.* = true;
            }
            f.nullable = f.nullable or g.nullable;
        }
    }
};

fn parquetColumns(a: A, meta: *const schema.FileMetaData) !Columns {
    const labels = try metadata.leafLabels(a, meta);
    const out: Columns = .{
        .fields = try a.alloc(C.Field, labels.names.len),
        .unsupported = try a.alloc(?[]const u8, labels.names.len),
        .mismatch = try a.alloc(bool, labels.names.len),
    };
    @memset(out.mismatch, false);
    var leaves: schema.LeafIterator = .init(meta.schema.items);
    while (leaves.next()) |leaf| {
        const i = leaf.index;
        const top = &meta.schema.items[leaf.top];
        const meaning: ?C.Meaning = if (labels.nested[i] or top.repetition_type == .REPEATED) null else meaningOf(leaf.element);
        // Only two columns with the same path have no name of their own. Then naming either is ambiguous.
        const label = labels.names[i] orelse try std.mem.join(a, ".", leaf.path);
        out.fields[i] = .{
            .name = try a.dupe(u8, label),
            .meaning = meaning orelse .text,
            .nullable = top.repetition_type != .REQUIRED,
        };
        out.unsupported[i] = if (meaning == null) try nameOf(a, top) else null;
    }
    return out;
}

pub fn meaningOf(e: *const schema.SchemaElement) ?C.Meaning {
    if (e.isNullType()) return .null_only;
    if (schema.isFloat16(e.*)) return C.Meaning.float16;
    if (decimal.kindFromSchema(e)) |k| {
        if (k.precision < 1 or k.precision > 38 or k.scale < 0 or k.scale > k.precision) return null;
        switch (k.physical) {
            .INT32, .INT64, .BYTE_ARRAY => {},
            .FIXED_LEN_BYTE_ARRAY => if (k.byte_width == 0 or k.byte_width > decimal.MAX_FLBA_BYTE_WIDTH) return null,
            else => return null,
        }
        return .{ .decimal = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) } };
    }
    if (e.effectiveLogicalType()) |lt| return switch (lt) {
        .STRING, .ENUM, .JSON => if (e.type == .BYTE_ARRAY) .text else null,
        .BSON => if (e.type == .BYTE_ARRAY) .{ .binary = .{ .always_base64 = true } } else null,
        .UUID => if (e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 16) .uuid else null,
        .UNKNOWN => blk: {
            if (e.type != .BYTE_ARRAY) break :blk null;
            const raw = e.rawLogicalType() orelse break :blk null;
            break :blk switch (raw) {
                .GEOMETRY, .GEOGRAPHY => .{ .binary = .{ .always_base64 = true } },
                else => null,
            };
        },
        .INTEGER => |i| switch (e.type orelse return null) {
            .INT32 => if (i.bitWidth == 8 or i.bitWidth == 16 or i.bitWidth == 32)
                .{ .int = .{ .bits = @intCast(i.bitWidth), .signed = i.isSigned } }
            else
                null,
            .INT64 => .{ .int = .{ .bits = 64, .signed = i.isSigned } },
            else => null,
        },
        .DATE => if (e.type == .INT32) .date else null,
        .TIME => |t| switch (e.type orelse return null) {
            .INT32 => if (t.unit == .MILLIS) .{ .time = .{ .unit = .millis, .utc = t.isAdjustedToUTC } } else null,
            .INT64 => switch (t.unit) {
                .MICROS => .{ .time = .{ .unit = .micros, .utc = t.isAdjustedToUTC } },
                .NANOS => .{ .time = .{ .unit = .nanos, .utc = t.isAdjustedToUTC } },
                .MILLIS => null,
            },
            else => null,
        },
        .TIMESTAMP => |t| if (e.type == .INT64) .{ .timestamp = .{
            .unit = switch (t.unit) {
                .MILLIS => .millis,
                .MICROS => .micros,
                .NANOS => .nanos,
            },
            .utc = t.isAdjustedToUTC,
        } } else null,
        else => null,
    };
    if (e.converted_type == .INTERVAL) {
        return if (e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 12) .interval else null;
    }
    if (e.converted_type != null) return null;
    return switch (e.type orelse return null) {
        .BOOLEAN => .boolean,
        .INT32 => C.Meaning.int32,
        .INT64 => C.Meaning.int64,
        .FLOAT => C.Meaning.float32,
        .DOUBLE => C.Meaning.float64,
        .INT96 => .int96,
        .BYTE_ARRAY => C.Meaning.bytes,
        .FIXED_LEN_BYTE_ARRAY => if (e.type_length) |len| if (len > 0)
            .{ .binary = .{ .fixed_len = @intCast(len) } }
        else
            null else null,
    };
}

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
    return if (e.type) |ty| @tagName(ty) else "a group of fields";
}

const CsvDescribed = struct { fields: []C.Field, cfg: Snapshot.CsvConfig };

fn csvFields(a: A, bytes: []const u8, csv_opts: csv.Options) !CsvDescribed {
    var failure: csv.Failure = undefined;
    var opts = csv_opts;
    if (!opts.strict) opts.sample_bytes = bytes.len;
    const p = try csv.plan(a, bytes, opts, &failure);
    const fields = try a.alloc(C.Field, p.names.len);
    for (fields, p.names, p.types) |*f, name, t| {
        f.* = .{ .name = name, .nullable = true, .meaning = switch (t.kind) {
            .boolean => .boolean,
            .int64 => C.Meaning.int64,
            .float64 => C.Meaning.float64,
            .null_only, .string => .text,
            else => return error.UnsupportedColumn,
        } };
    }
    const nulls = try a.alloc([]const u8, p.nulls.len);
    for (nulls, p.nulls) |*dst, tok| dst.* = try a.dupe(u8, tok);
    return .{
        .fields = fields,
        .cfg = .{ .dialect = p.dialect, .header = p.header, .nulls = nulls },
    };
}

test "spine read: CSV inference uses all nonempty values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f = (try csvFields(arena.allocator(), "k1,k2,v\n1,2,\n,word,3\n", .{})).fields;
    try std.testing.expectEqualStrings("k2", f[1].name);
    try std.testing.expect(f[0].lane() == .int and f[1].lane() == .bytes and f[2].lane() == .int and f[2].nullable);
}

test "spine read: a column of an unknown type keeps its place and says what it is" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { file: []const u8, columns: []const u8 };
    for ([_]Case{
        .{ .file = "nested_key_shape", .columns = "tags.key_value.key: MAP, tags.key_value.value: MAP, ts int, " ++
            "flag boolean, name bytes, ratio double, " },
        .{ .file = "dotted_twin", .columns = "a.b int, \"a\".\"b\": a group of fields, " },
        .{ .file = "list_int64", .columns = "id int, l.list.element: LIST, " },
        .{ .file = "mixed_int96", .columns = "h wide, g int, " },
        .{ .file = "decimal_exact", .columns = "k bytes, i int, d9 int, d18 int, d38 wide, big wide, dn int, " },
    }) |case| {
        const src = try describe(null, a, try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{case.file}));
        var text: std.ArrayList(u8) = .empty;
        var left = src.unsupported;
        for (src.schema, 0..) |f, id| {
            if (left.len > 0 and left[0].column.index() == id) {
                try text.print(a, "{s}: {s}, ", .{ f.name, left[0].type });
                left = left[1..];
            } else try text.print(a, "{s} {t}, ", .{ f.name, f.lane() });
        }
        try t.expectEqualStrings(case.columns, text.items[0..@min(text.items.len, case.columns.len)]);
        try t.expect(src.facts != null);
    }
}

test "spine read: a folder may hold CSV and Parquet files, whichever comes first" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const flat = try std.Io.Dir.cwd().readFileAlloc(io, "ci/fixtures/parquet/list_int64.parquet", a, .unlimited);
    for ([_][2][]const u8{ .{ "a.csv", "b.parquet" }, .{ "b.csv", "a.parquet" } }) |names| {
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(io, .{ .sub_path = names[0], .data = "id\n1\n" });
        try tmp.dir.writeFile(io, .{ .sub_path = names[1], .data = flat });
        const all = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(io, ".", a), "*" });
        // The other columns are missing from the CSV file, which only a look at both can tell.
        try t.expectError(error.SchemaMismatch, describe(null, a, all));
    }
}

test "spine read: conflicting column types across files are marked as mismatch" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.csv", .data = "id,v\n1,10\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.csv", .data = "id,v\n2,hello\n" });
    const glob = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(io, ".", a), "*.csv" });
    const src = try describe(null, a, glob);
    try t.expectEqual(@as(usize, 1), src.unsupported.len);
    try t.expectEqual(@as(usize, 1), src.unsupported[0].column.index());
    try t.expectEqual(C.Source.Unsupported.Reason.mismatch, src.unsupported[0].reason);
}
