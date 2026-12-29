//! Rows on their way into a Parquet file, in the form its encoder takes. Tiles are taken in one column at a time, and
//! after that nobody looks at a single value again before it is encoded.
const std = @import("std");
const C = @import("../contract.zig");
const work = @import("../work/rows.zig");
const schema = @import("../../core/schema.zig");
const encoder = @import("../../core/writer/encoder.zig");
const compression = @import("../../core/parquet/compression.zig");
const dec_sum = @import("../../core/dec_sum.zig");
/// Some values of a column, as the encoder takes them.
pub const Encoded = @import("../../core/parquet/column_view.zig").Column;
const Allocator = std.mem.Allocator;
const Lanes = work.Lanes;

/// Where rows that are encoded are cut into row groups: a group ends with the row that makes it so many rows, or so many
/// bytes of values as PLAIN would store them. Both come from what the caller asks for alone. So a file is the same for
/// every number of workers, in every attempt, and on every machine.
pub const Cuts = struct {
    rows: usize = 131_072,
    bytes: u64 = 64 << 20,

    /// With a memory limit that somebody set, not one that zpq found out: a row group takes a sixteenth of it at most.
    pub fn under(cuts: Cuts, max_memory: ?usize) Cuts {
        const most = max_memory orelse return cuts;
        return .{ .rows = cuts.rows, .bytes = @max(1, @min(cuts.bytes, most / 16)) };
    }
};

/// A column of the file, and where its values come from.
pub const Leaf = struct {
    /// Which slot of the answer it is, and which element of the file's schema.
    slot: usize,
    element: usize,
    path: []const []const u8,
    /// The slots that say whether the groups around it are there, from the outermost, for those that may not be.
    around: []const usize = &.{},
    nullable: bool,
    /// A row can have several values of it. Such a column comes in whole row groups alone.
    repeated: bool = false,
    /// Non-null for an `avg_state` decimal `__sum` leaf carrying 24 LE two's-complement `i192` bytes.
    avg_decimal_scale: ?i8 = null,

    pub fn maxLevel(leaf: Leaf) u32 {
        return @intCast(leaf.around.len + @intFromBool(leaf.nullable));
    }

    /// The definition level in each of these lanes, and whether any is below the highest. A group that isn't there ends
    /// it, whatever is said of those inside.
    fn levels(leaf: Leaf, tile: C.Tile, lanes: Lanes, buffer: *[work.block]u32) !struct { []const u32, bool } {
        const most = leaf.maxLevel();
        const out = buffer[0..lanes.each.len];
        @memset(out, most);
        const own = tile.columns[leaf.slot].valid;
        if (own.len > 0) {
            // One too many stands for a NULL that must not be, unless a group around it isn't there.
            const absent = if (leaf.nullable) most - 1 else most + 1;
            for (out, lanes.each) |*level, lane| level.* = if (C.isSet(own, lane)) most else absent;
        }
        var n = leaf.around.len;
        while (n > 0) {
            n -= 1;
            const there = tile.columns[leaf.around[n]].valid;
            if (there.len > 0) for (out, lanes.each) |*level, lane| {
                level.* = if (C.isSet(there, lane)) level.* else @intCast(n);
            };
        }
        var low = most;
        var high = most;
        for (out) |level| {
            low = @min(low, level);
            high = @max(high, level);
        }
        if (high > most) return error.SchemaMismatch;
        return .{ out, low < most };
    }
};

/// What the caller wants of the file.
pub const Options = struct {
    /// Requested output codec. Null keeps each raw-copied chunk's source codec and encodes tiles with SNAPPY.
    codec: ?schema.CompressionCodec = null,
    zstd: compression.ZstdPlan = .{},
    parquet_version: schema.ParquetVersion = .v2,
    /// Where rows that are encoded are cut. `Cuts.under` puts in what the caller allows to be held.
    cuts: Cuts = .{},
    /// A copied chunk that gets another codec is recompressed in runs of pages, each of so many unpacked bytes or more.
    /// Less isn't worth handing to somebody else. It makes no difference to the file.
    recoded_at_once: usize = 1 << 20,
    /// Automatically write split-block Bloom filters on newly encoded, fully dictionary-encoded chunks.
    dictionary_bloom: bool = true,
    /// Explicit `--bloom-filter COL[:FPP]` probabilities by output leaf index (null where none requested).
    bloom_fpp: []const ?f64 = &.{},
    /// Drop all carried source metadata claims (statistics, page-header statistics, page indexes,
    /// and carried Bloom filters) from copied, recompressed, and coalesced chunks (`--scan-all`).
    strip_carried_claims: bool = false,
};

/// What is settled of a file before its first row, for everybody who makes a part of it.
pub const File = struct {
    out_schema: C.Schema,
    elements: []const schema.SchemaElement,
    leaves: []const Leaf,
    options: Options,

    /// How often the Bloom filter of leaf `n` may be wrong, if one was asked for.
    fn falsePositives(file: File, n: usize) ?f64 {
        return if (n < file.options.bloom_fpp.len) file.options.bloom_fpp[n] else null;
    }

    /// Column `n` of a row group. What this returns is in `kept`, and borrows nothing else but the file's schema.
    pub fn encode(file: File, scratch: Allocator, kept: Allocator, n: usize, values: Encoded) !encoder.EncodedColumn {
        const leaf = file.leaves[n];
        const fl: ?@import("../../core/float_list.zig").Float = switch (file.out_schema[leaf.slot].meaning) {
            .float_list => |f| f,
            else => null,
        };
        const plan = try encoder.plan(scratch, .{
            .values = values,
            .schema_elem = &file.elements[leaf.element],
            .path_in_schema = leaf.path,
            .in_optional_group = if (fl != null) leaf.nullable else leaf.around.len > 0,
            .codec = file.options.codec orelse .SNAPPY,
            .zstd = file.options.zstd,
            .parquet_version = file.options.parquet_version,
            .bloom_fpp = file.falsePositives(n),
            .dictionary_bloom = file.options.dictionary_bloom,
            .float_list = fl,
        });
        const pages = try scratch.alloc(encoder.BuiltPage, plan.pageCount());
        for (pages, 0..) |*page, at| page.* = try plan.page(scratch, at);
        return plan.finish(kept, pages);
    }
};

/// How the encoder takes a column's values.
const Form = enum {
    boolean,
    nothing,
    decimal,
    decimal_wide_24,
    int32,
    uint32,
    int64,
    uint64,
    int64_from_wide,
    instant96,
    half,
    float,
    double,
    text,
    float_list,

    fn of(field: C.Field, elem: *const schema.SchemaElement) !Form {
        return switch (field.meaning) {
            .boolean => .boolean,
            .null_only => .nothing,
            .decimal => .decimal,
            .int => |int| if (elem.type == .INT32)
                (if (int.signed) .int32 else .uint32)
            else if (int.bits > 64)
                .int64_from_wide
            else if (!int.signed and int.bits == 64)
                .uint64
            else
                .int64,
            .float => if (elem.type == .FIXED_LEN_BYTE_ARRAY) .half else if (elem.type == .FLOAT) .float else .double,
            .date, .time, .timestamp => if (elem.type == .INT32) .int32 else .int64,
            .int96 => if (elem.type == .INT96) error.INT96ReencodeNotSupported else .instant96,
            .text, .json, .binary, .uuid, .interval => .text,
            .float_list => .float_list,
        };
    }

    fn stored(form: Form) std.meta.Tag(Encoded) {
        return switch (form) {
            .boolean => .boolean,
            .decimal, .decimal_wide_24 => .i128,
            .nothing, .int32, .uint32 => .i32,
            .int64, .uint64, .int64_from_wide, .instant96 => .i64,
            .float => .f32,
            .double => .f64,
            .half, .text, .float_list => .string,
        };
    }
};

/// One column of some rows.
const Column = struct {
    form: Form,
    /// What a value takes as PLAIN stores it, in bits. Null for text of any length, which takes four bytes more than it has.
    width: ?u64,
    most: u32,
    values: Lists,
    /// Text that comes in codes is in here, and not in `values`.
    coded: ?Coded = null,
    /// Whether text has to come by row whatever it comes in. A Bloom filter that someone asked for has all entries of the
    /// dictionary that the encoder gets, and some of them may be in none of a row group's rows.
    by_row: bool = false,
    /// The definition level of each row, or nothing as long as each has the highest.
    levels: std.ArrayList(u32) = .empty,

    const Lists = union(std.meta.Tag(Encoded)) {
        i32: std.ArrayList(i32),
        i64: std.ArrayList(i64),
        f32: std.ArrayList(f32),
        f64: std.ArrayList(f64),
        string: std.ArrayList([]const u8),
        boolean: std.ArrayList(bool),
        i128: std.ArrayList(i128),
    };

    fn init(form: Form, most: u32, elem: *const schema.SchemaElement) Column {
        return .{
            .form = form,
            .most = most,
            .width = if (form == .float_list) null else switch (elem.type orelse .BYTE_ARRAY) {
                .BOOLEAN => 1,
                .INT32, .FLOAT => 32,
                .INT64, .DOUBLE => 64,
                .INT96 => 96,
                .FIXED_LEN_BYTE_ARRAY => 8 * @as(u64, @intCast(@max(0, elem.type_length orelse 0))),
                .BYTE_ARRAY => null,
            },
            .values = switch (form.stored()) {
                inline else => |tag| @unionInit(Lists, @tagName(tag), .empty),
            },
        };
    }

    fn deinit(c: *Column, a: Allocator) void {
        switch (c.values) {
            inline else => |*list| list.clearAndFree(a),
        }
        if (c.coded) |*coded| coded.deinit(a);
        c.coded = null;
        c.levels.clearAndFree(a);
    }

    fn present(c: *const Column, row: usize) bool {
        return c.levels.items.len == 0 or c.levels.items[row] == c.most;
    }

    /// What the values of these rows take, in bits.
    fn bits(c: *const Column, from: usize, to: usize) u64 {
        if (c.width) |width| {
            var n: u64 = to - from;
            if (c.levels.items.len > 0) {
                n = 0;
                for (c.levels.items[from..to]) |level| n += @intFromBool(level == c.most);
            }
            return n * width;
        }
        var sum: u64 = 0;
        if (c.coded) |*coded| {
            for (coded.codes.items[from..to], from..) |code, row| {
                if (c.present(row)) sum += 8 * (4 + @as(u64, coded.entries.items[code].len));
            }
        } else for (c.values.string.items[from..to], from..) |text, row| {
            const extra: u64 = if (c.form == .float_list) 0 else 4;
            if (c.present(row)) sum += 8 * (extra + @as(u64, text.len));
        }
        return sum;
    }

    /// The text of these rows, where one without a value has none.
    fn texts(c: *const Column, from: usize, out: [][]const u8) void {
        const coded = if (c.coded) |*coded| coded else return @memcpy(out, c.values.string.items[from..][0..out.len]);
        for (out, coded.codes.items[from..][0..out.len], from..) |*to, code, row| {
            to.* = if (c.present(row)) coded.entries.items[code] else "";
        }
    }
};

/// The text of a column, each different one once, and which of them each row has. So nobody has to hash the text of
/// every row, neither here nor in the encoder.
const Coded = struct {
    codes: std.ArrayList(u32) = .empty,
    entries: std.ArrayList([]const u8) = .empty,
    places: std.StringHashMapUnmanaged(u32) = .empty,
    /// Which entry each code of the last dictionary was. For a later tile that is a guess, since it may have another
    /// dictionary, whatever lies where this one did.
    found: []Found = &.{},

    const Found = struct { tile: u32 = 0, place: u32 = 0 };
    /// Stands for a row without a value.
    const absent = std.math.maxInt(u32);

    fn deinit(coded: *Coded, a: Allocator) void {
        coded.codes.deinit(a);
        coded.entries.deinit(a);
        coded.places.deinit(a);
        a.free(coded.found);
    }

    /// About what finding so many different texts takes, with a dictionary of this size: an entry has its text's place,
    /// and the table over them is up to half empty.
    fn tables(entries: usize, dictionary: usize) u64 {
        return 64 * @as(u64, entries) + @sizeOf(Found) * @as(u64, dictionary);
    }
};

/// Some rows, at most as many as one row group has.
pub const Rows = struct {
    allocator: Allocator,
    leaves: []const Leaf,
    cuts: Cuts,
    columns: []Column,
    /// So many bytes may the tables of one column in codes take. For all columns with text together that is a quarter of
    /// what a row group has. Where the texts are many and short, they would take more than the rows do.
    tables: u64,
    /// The bytes of all text in there. Long ones are taken by themselves: with each block an arena takes half of all it
    /// has once more.
    text: std.heap.ArenaAllocator,
    longer: std.ArrayList([]u8) = .empty,
    len: usize = 0,
    /// What all values take, as `Cuts` counts them.
    bits: u64 = 0,
    /// The same for the rows before some of them, so that nobody has to go through all to find out where a group ends.
    marks: std.ArrayList(Mark) = .empty,
    /// How many tiles have come.
    tiles: u32 = 0,

    const Mark = struct { rows: usize, bits: u64 };
    /// So many bytes of text that come at once are long.
    pub const long = 1 << 20;

    pub fn init(a: Allocator, file: File) !Rows {
        const columns = try a.alloc(Column, file.leaves.len);
        errdefer a.free(columns);
        var texts: u64 = 0;
        for (columns, file.leaves, 0..) |*column, leaf, n| {
            const elem = &file.elements[leaf.element];
            const form: Form = if (leaf.avg_decimal_scale != null) .decimal_wide_24 else try .of(file.out_schema[leaf.slot], elem);
            column.* = .init(form, leaf.maxLevel(), elem);
            column.by_row = file.falsePositives(n) != null or form == .float_list;
            texts += @intFromBool(form == .text);
        }
        return .{
            .allocator = a,
            .leaves = file.leaves,
            .cuts = file.options.cuts,
            .columns = columns,
            .tables = file.options.cuts.bytes / (4 * @max(1, texts)),
            .text = .init(a),
        };
    }

    pub fn deinit(r: *Rows) void {
        for (r.columns) |*column| column.deinit(r.allocator);
        r.allocator.free(r.columns);
        r.marks.deinit(r.allocator);
        r.text.deinit();
        for (r.longer.items) |own| r.allocator.free(own);
        r.longer.deinit(r.allocator);
        r.* = undefined;
    }

    pub const Filled = enum { all_in, full };

    /// Take in the kept rows of a tile from lane `from` on, until all are in or these make a full row group. Then `from`
    /// is where the rest begins.
    pub fn fill(r: *Rows, tile: C.Tile, from: *usize) !Filled {
        var buffer: [work.block]u32 = undefined;
        r.tiles += 1;
        while (true) {
            std.debug.assert(!r.full());
            var next = from.*;
            const lanes = work.nextBlock(tile, &next, buffer[0..@min(work.block, r.cuts.rows - r.len)]) orelse return .all_in;
            const had = r.len;
            errdefer r.shrink(had);
            try r.append(tile, lanes);
            if (r.bits >= 8 *| r.cuts.bytes) {
                const to = r.cut(0, r.cuts.rows, 8 *| r.cuts.bytes);
                if (to < r.len) next = lanes.each[to - had];
                r.shrink(to);
            }
            from.* = next;
            if (r.full()) return .full;
        }
    }

    fn full(r: *const Rows) bool {
        return r.len >= r.cuts.rows or r.bits >= 8 *| r.cuts.bytes;
    }

    /// Where a group ends that these rows go into from row `from` on, and that has room for so many rows and bits: after
    /// the row that fills it, or after the last one here.
    pub fn cut(r: *const Rows, from: usize, rows: usize, bits: u64) usize {
        const most = @min(r.len, from +| rows);
        const start = r.before(from);
        if (r.before(most) - start < bits) return most;
        var at = from;
        var sum: u64 = 0;
        for (r.marks.items) |mark| if (mark.rows > from) {
            if (mark.bits - start >= bits) break;
            at = mark.rows;
            sum = mark.bits - start;
        };
        while (at < most) {
            for (r.columns) |*column| sum += column.bits(at, at + 1);
            at += 1;
            if (sum >= bits) break;
        }
        return at;
    }

    /// What the values of the rows before this one take, in bits.
    pub fn before(r: *const Rows, row: usize) u64 {
        if (row == r.len) return r.bits;
        var n = r.marks.items.len;
        while (n > 0 and r.marks.items[n - 1].rows > row) n -= 1;
        const mark: Mark = if (n > 0) r.marks.items[n - 1] else .{ .rows = 0, .bits = 0 };
        var sum = mark.bits;
        for (r.columns) |*column| sum += column.bits(mark.rows, row);
        return sum;
    }

    /// Only the first `len` rows stay.
    fn shrink(r: *Rows, len: usize) void {
        r.bits = r.before(@min(len, r.len));
        r.len = @min(len, r.len);
        for (r.columns) |*column| {
            switch (column.values) {
                inline else => |*list| list.items.len = @min(list.items.len, len),
            }
            if (column.coded) |*coded| coded.codes.items.len = @min(coded.codes.items.len, len);
            column.levels.items.len = @min(column.levels.items.len, len);
        }
        while (r.marks.items.len > 0 and r.marks.items[r.marks.items.len - 1].rows > len) _ = r.marks.pop();
    }

    fn append(r: *Rows, tile: C.Tile, lanes: Lanes) !void {
        const n = lanes.each.len;
        var levels: [work.block]u32 = undefined;
        var bits: u64 = 0;
        for (r.columns, r.leaves) |*column, leaf| {
            const own, const below = try leaf.levels(tile, lanes, &levels);
            if (below or column.levels.items.len > 0) try r.takeLevels(column, own);
            try r.take(column, tile.columns[leaf.slot], lanes);
            bits += column.bits(r.len, r.len + n);
        }
        const marked = if (r.marks.getLastOrNull()) |mark| mark.rows else 0;
        if (r.len + n - marked >= work.block) try r.marks.append(r.allocator, .{ .rows = r.len + n, .bits = r.bits + bits });
        r.len += n;
        r.bits += bits;
    }

    /// Take in these rows as well, with their text.
    pub fn add(r: *Rows, other: *const Rows, from: usize, to: usize) !void {
        r.tiles += 1;
        for (r.columns, other.columns) |*column, *its| {
            if (its.levels.items.len > 0)
                try r.takeLevels(column, its.levels.items[from..to])
            else if (column.levels.items.len > 0) {
                try r.room(&column.levels, to - from);
                column.levels.appendNTimesAssumeCapacity(column.most, to - from);
            }
            switch (column.values) {
                .string => |*list| if (its.coded) |*theirs| {
                    if (try r.takeCodes(column, theirs.entries.items, theirs.codes.items[from..to])) continue;
                    var buffer: [work.block][]const u8 = undefined;
                    var at = from;
                    while (at < to) {
                        const some = buffer[0..@min(buffer.len, to - at)];
                        its.texts(at, some);
                        try r.takeText(list, some);
                        at += some.len;
                    }
                } else {
                    try r.byRow(column);
                    try r.takeText(list, its.values.string.items[from..to]);
                },
                inline else => |*list, tag| {
                    try r.room(list, to - from);
                    list.appendSliceAssumeCapacity(@field(its.values, @tagName(tag)).items[from..to]);
                },
            }
        }
        r.len += to - from;
        r.bits += other.before(to) - other.before(from);
    }

    /// Until the first level below the highest there is no list of them.
    fn takeLevels(r: *Rows, column: *Column, levels: []const u32) !void {
        const had = column.levels.items.len;
        try r.room(&column.levels, r.len + levels.len - had);
        column.levels.appendNTimesAssumeCapacity(column.most, r.len - had);
        column.levels.appendSliceAssumeCapacity(levels);
    }

    fn takeText(r: *Rows, list: *std.ArrayList([]const u8), values: []const []const u8) !void {
        try r.room(list, values.len);
        var bytes: usize = 0;
        for (values) |value| bytes += value.len;
        const own = try r.bytesFor(bytes);
        var at: usize = 0;
        for (values) |value| {
            @memcpy(own[at..][0..value.len], value);
            list.appendAssumeCapacity(own[at..][0..value.len]);
            at += value.len;
        }
    }

    fn bytesFor(r: *Rows, n: usize) ![]u8 {
        if (n < long) return r.text.allocator().alloc(u8, n);
        try r.longer.ensureUnusedCapacity(r.allocator, 1);
        r.longer.appendAssumeCapacity(try r.allocator.alloc(u8, n));
        return r.longer.items[r.longer.items.len - 1];
    }

    fn keep(r: *Rows, text: []const u8) ![]const u8 {
        const own = try r.bytesFor(text.len);
        @memcpy(own, text);
        return own;
    }

    /// Take in text by its codes in a dictionary, or say that it has to come by row. That is so once some of the column
    /// has, and where a row group can't have so many different texts that the file gets a dictionary too, or where finding
    /// them again would take too much memory. What the file has in it doesn't depend on that.
    fn takeCodes(r: *Rows, column: *Column, dictionary: []const []const u8, codes: []const u32) !bool {
        if (r.len == 0 and column.coded == null and !column.by_row) column.coded = .{};
        const coded = if (column.coded) |*coded| coded else return false;
        const a = r.allocator;
        if (dictionary.len > r.cuts.rows or Coded.tables(coded.entries.items.len, dictionary.len) > r.tables) {
            try r.byRow(column);
            return false;
        }
        if (dictionary.len > coded.found.len) {
            const more = try a.alloc(Coded.Found, dictionary.len);
            @memcpy(more[0..coded.found.len], coded.found);
            @memset(more[coded.found.len..], .{});
            a.free(coded.found);
            coded.found = more;
        }
        try r.room(&coded.codes, codes.len);
        for (codes) |code| {
            if (code == Coded.absent) {
                if (coded.entries.items.len == 0) try coded.entries.append(a, "");
                coded.codes.appendAssumeCapacity(0);
                continue;
            }
            const found = &coded.found[code];
            if (found.tile != r.tiles) {
                const place = try r.placeOf(coded, dictionary[code], found.*);
                found.* = .{ .tile = r.tiles, .place = place };
            }
            coded.codes.appendAssumeCapacity(found.place);
        }
        const entries = coded.entries.items.len;
        if (entries > encoder.stringDictMaxEntries(r.cuts.rows) or Coded.tables(entries, coded.found.len) > r.tables)
            try r.byRow(column);
        return true;
    }

    fn placeOf(r: *Rows, coded: *Coded, text: []const u8, guess: Coded.Found) !u32 {
        if (guess.tile > 0 and std.mem.eql(u8, coded.entries.items[guess.place], text)) return guess.place;
        try coded.entries.ensureUnusedCapacity(r.allocator, 1);
        const at = try coded.places.getOrPut(r.allocator, text);
        if (at.found_existing) return at.value_ptr.*;
        at.key_ptr.* = r.keep(text) catch |err| {
            coded.places.removeByPtr(at.key_ptr);
            return err;
        };
        at.value_ptr.* = @intCast(coded.entries.items.len);
        coded.entries.appendAssumeCapacity(at.key_ptr.*);
        return at.value_ptr.*;
    }

    /// From here on the column has its text by row.
    fn byRow(r: *Rows, column: *Column) !void {
        const coded = if (column.coded) |*coded| coded else return;
        const list = &column.values.string;
        const n = coded.codes.items.len;
        try r.room(list, n);
        column.texts(0, list.addManyAsSliceAssumeCapacity(n));
        coded.deinit(r.allocator);
        column.coded = null;
    }

    /// Where a row has no value, the encoder gets a zero.
    fn take(r: *Rows, column: *Column, from: C.Column, lanes: Lanes) !void {
        switch (column.form) {
            .nothing => {
                try r.room(&column.values.i32, lanes.each.len);
                column.values.i32.appendNTimesAssumeCapacity(0, lanes.each.len);
            },
            .boolean => try r.each(&column.values.boolean, .boolean, from, lanes, exactly(bool)),
            .decimal => switch (from.lane()) {
                .int => try r.each(&column.values.i128, .int, from, lanes, exactly(i128)),
                .wide => try r.each(&column.values.i128, .wide, from, lanes, exactly(i128)),
                else => return error.SchemaMismatch,
            },
            .decimal_wide_24 => {
                var buffer: [work.block]C.Text = undefined;
                const values = try valuesOf(.bytes, from, lanes, &buffer);
                try r.room(&column.values.i128, values.len);
                const out = column.values.i128.addManyAsSliceAssumeCapacity(values.len);
                errdefer column.values.i128.items.len -= values.len;
                for (out, values, lanes.each) |*to, bytes, lane| {
                    if (!C.isSet(from.valid, lane)) {
                        to.* = 0;
                        continue;
                    }
                    to.* = try dec_sum.fit38(try dec_sum.readI192Le(bytes));
                }
            },
            .int32 => try r.each(&column.values.i32, .int, from, lanes, within(i32, i32, error.Overflow)),
            .uint32 => try r.each(&column.values.i32, .int, from, lanes, within(u32, i32, error.Overflow)),
            .int64 => try r.each(&column.values.i64, .int, from, lanes, exactly(i64)),
            .uint64 => try r.each(&column.values.i64, .wide, from, lanes, within(u64, i64, error.Overflow)),
            .int64_from_wide => try r.each(&column.values.i64, .wide, from, lanes, within(i64, i64, error.AggIntTooWide)),
            .instant96 => try r.each(&column.values.i64, .wide, from, lanes, within(i64, i64, error.Int96OutOfRange)),
            .float => try r.each(&column.values.f32, .double, from, lanes, struct {
                const failure: ?anyerror = null;
                fn as(value: f64) f32 {
                    return @floatCast(value);
                }
            }),
            .double => try r.each(&column.values.f64, .double, from, lanes, exactly(f64)),
            .half => {
                var buffer: [work.block]f64 = undefined;
                const values = try valuesOf(.double, from, lanes, &buffer);
                try r.room(&column.values.string, values.len);
                const own = try r.text.allocator().alloc([2]u8, values.len);
                for (values, own) |value, *to| {
                    std.mem.writeInt(u16, to, @bitCast(@as(f16, @floatCast(value))), .little);
                    column.values.string.appendAssumeCapacity(to);
                }
            },
            .text, .float_list => {
                if (column.form == .text and from.data == .dictionary and from.data.dictionary.values == .bytes) {
                    const its = from.data.dictionary;
                    var codes: [work.block]u32 = undefined;
                    const own = codes[0..lanes.each.len];
                    for (own, lanes.each) |*code, lane| code.* = if (C.isSet(from.valid, lane)) its.codes[lane] else Coded.absent;
                    if (try r.takeCodes(column, its.values.bytes, own)) return;
                } else try r.byRow(column);
                var buffer: [work.block]C.Text = undefined;
                try r.takeText(&column.values.string, try valuesOf(.bytes, from, lanes, &buffer));
            },
        }
    }

    fn each(r: *Rows, list: anytype, comptime lane: C.Lane, from: C.Column, lanes: Lanes, comptime store: type) !void {
        var buffer: [work.block]work.Of(lane) = undefined;
        const values = try valuesOf(lane, from, lanes, &buffer);
        try r.room(list, values.len);
        const out = list.addManyAsSliceAssumeCapacity(values.len);
        if (store.failure) |failure| {
            errdefer list.items.len -= values.len;
            var fits = true;
            for (values) |value| fits = fits and store.fits(value);
            if (!fits) return failure;
        }
        for (out, values) |*to, value| to.* = store.as(value);
    }

    /// Room for `n` more. How large a list gets depends on its rows alone, not on how many come at once.
    fn room(r: *const Rows, list: anytype, n: usize) !void {
        const need = list.items.len + n;
        if (need <= list.capacity) return;
        var capacity: usize = 64;
        while (capacity < need) capacity *= 2;
        try list.ensureTotalCapacityPrecise(r.allocator, @max(need, @min(capacity, r.cuts.rows)));
    }

    /// Column `n` is encoded, so its values are no longer needed. The text stays until all are.
    pub fn done(r: *Rows, n: usize) void {
        r.columns[n].deinit(r.allocator);
    }
};

/// Some rows out of these.
pub const Part = struct { rows: *Rows, from: usize, to: usize };

/// Column `n` of these rows together, as the encoder takes it. It borrows from them if they are in one place already.
pub fn encodable(a: Allocator, parts: []const Part, n: usize) !Encoded {
    var len: usize = 0;
    var below = false;
    for (parts) |part| {
        const column = &part.rows.columns[n];
        len += part.to - part.from;
        if (column.levels.items.len > 0) for (column.levels.items[part.from..part.to]) |level| {
            below = below or level < column.most;
        };
    }
    const first = &parts[0].rows.columns[n];
    const levels: ?[]const u32 = if (!below)
        null
    else if (parts.len == 1)
        first.levels.items[parts[0].from..parts[0].to]
    else together: {
        const all = try a.alloc(u32, len);
        var at: usize = 0;
        for (parts) |part| {
            const own = part.rows.columns[n].levels.items;
            const to = all[at..][0 .. part.to - part.from];
            if (own.len > 0) @memcpy(to, own[part.from..part.to]) else @memset(to, first.most);
            at += to.len;
        }
        break :together all;
    };
    if (try codesOf(a, parts, n, len)) |its| return .{ .string = .{
        .values = &.{},
        .codes = its.codes,
        .dict = its.entries,
        .def_levels = levels,
        .max_def = first.most,
        .has_nulls = below,
    } };
    switch (first.values) {
        inline else => |list, tag| {
            const values = if (tag == .string and parts.len > 1) together: {
                const all = try a.alloc([]const u8, len);
                var at: usize = 0;
                for (parts) |part| {
                    part.rows.columns[n].texts(part.from, all[at..][0 .. part.to - part.from]);
                    at += part.to - part.from;
                }
                break :together all;
            } else if (parts.len == 1) list.items[parts[0].from..parts[0].to] else together: {
                const all = try a.alloc(std.meta.Elem(@TypeOf(list.items)), len);
                var at: usize = 0;
                for (parts) |part| {
                    const own = @field(part.rows.columns[n].values, @tagName(tag)).items[part.from..part.to];
                    @memcpy(all[at..][0..own.len], own);
                    at += own.len;
                }
                break :together all;
            };
            return @unionInit(Encoded, @tagName(tag), .{
                .values = values,
                .def_levels = levels,
                .max_def = first.most,
                .has_nulls = below,
            });
        },
    }
}

/// Which text each row of column `n` has, if all these rows have it in codes.
fn codesOf(a: Allocator, parts: []const Part, n: usize, len: usize) !?struct { codes: []const u32, entries: []const []const u8 } {
    for (parts) |part| if (part.rows.columns[n].coded == null) return null;
    if (parts.len == 1) {
        const coded = &parts[0].rows.columns[n].coded.?;
        return .{ .codes = coded.codes.items[parts[0].from..parts[0].to], .entries = coded.entries.items };
    }
    const codes = try a.alloc(u32, len);
    var entries: std.ArrayList([]const u8) = .empty;
    var places: std.StringHashMapUnmanaged(u32) = .empty;
    var at: usize = 0;
    for (parts) |part| {
        const coded = &part.rows.columns[n].coded.?;
        const found = try a.alloc(u32, coded.entries.items.len);
        @memset(found, Coded.absent);
        for (codes[at..][0 .. part.to - part.from], coded.codes.items[part.from..part.to]) |*code, own| {
            if (found[own] == Coded.absent) {
                const place = try places.getOrPutValue(a, coded.entries.items[own], @intCast(entries.items.len));
                if (place.value_ptr.* == entries.items.len) try entries.append(a, place.key_ptr.*);
                found[own] = place.value_ptr.*;
            }
            code.* = found[own];
        }
        at += part.to - part.from;
    }
    return .{ .codes = codes, .entries = entries.items };
}

fn valuesOf(comptime lane: C.Lane, from: C.Column, lanes: Lanes, buffer: *[work.block]work.Of(lane)) ![]const work.Of(lane) {
    if (from.data == .omitted or from.lane() != lane) return error.SchemaMismatch;
    return work.flat(lane, from, lanes, buffer);
}

fn exactly(comptime To: type) type {
    return struct {
        const failure: ?anyerror = null;
        fn as(value: anytype) To {
            return value;
        }
    };
}

/// A value that has to be a `Fits`, and is stored with the bits of a `To`.
fn within(comptime Fits: type, comptime To: type, comptime err: anyerror) type {
    return struct {
        const failure: ?anyerror = err;
        fn fits(value: anytype) bool {
            return value >= std.math.minInt(Fits) and value <= std.math.maxInt(Fits);
        }
        fn as(value: anytype) To {
            return @bitCast(@as(Fits, @intCast(value)));
        }
    };
}

test "parquet rows: text in codes takes no more memory than by row where few rows share a text" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .converted_type = .UTF8, .scale = null, .precision = null, .field_id = null };
    // A row group of 256 KiB has 1,170 rows of these sixteen columns.
    const wide = 16;
    const n = 4096;
    const file: File = .{
        .out_schema = &@as([wide]C.Field, @splat(.{ .name = "s", .meaning = .text, .nullable = false })),
        .elements = &@as([wide]schema.SchemaElement, @splat(elem)),
        .leaves = leaves: {
            const leaves = try a.alloc(Leaf, wide);
            for (leaves, 0..) |*leaf, i| leaf.* = .{ .slot = i, .element = i, .path = &.{"s"}, .nullable = false };
            break :leaves leaves;
        },
        .options = .{ .cuts = .{ .bytes = 256 << 10 } },
    };
    const codes = try a.alloc(u32, n);
    for (codes, 0..) |*code, lane| code.* = @intCast(lane);
    // A dictionary that is larger than its rows, one that grows with them, and a small one, which stays.
    for ([_]usize{ 100_000, n, 7 }) |different| {
        const texts = try a.alloc([]const u8, different);
        for (texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(a, "v-{x:0>8}", .{i});
        const by_row = try a.alloc([]const u8, n);
        for (by_row, codes, 0..) |*text, *code, lane| {
            code.* = @intCast(lane % different);
            text.* = texts[code.*];
        }
        var taken: [2]usize = undefined;
        for (&taken, 0..) |*bytes, way| {
            var counted: std.testing.FailingAllocator = .init(t.allocator, .{});
            var rows: Rows = try .init(counted.allocator(), file);
            defer rows.deinit();
            const column: C.Column = .{ .data = if (way == 0) .{ .bytes = by_row } else .{ .dictionary = .{ .values = .{ .bytes = texts }, .codes = codes } } };
            var from: usize = 0;
            try t.expectEqual(.full, try rows.fill(.{ .len = n, .columns = &@as([wide]C.Column, @splat(column)) }, &from));
            try t.expectEqual((256 << 10) / (14 * wide) + 1, rows.len);
            try t.expectEqual(way > 0 and different == 7, rows.columns[0].coded != null);
            bytes.* = counted.allocated_bytes;
        }
        errdefer std.debug.print("{d} different texts: {d} bytes by row, {d} in codes\n", .{ different, taken[0], taken[1] });
        try t.expect(taken[1] <= taken[0] + taken[0] / 4);
    }
}

test "parquet rows: text in codes makes the same chunk as text by row, from one place and from several" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .OPTIONAL, .name = "s", .num_children = null, .converted_type = .UTF8, .scale = null, .precision = null, .field_id = null };
    const n = 4096;
    // So many different texts: one, a few, just as many as a row group's dictionary may have, one more, and more than
    // are left alone here.
    for ([_]usize{ 1, 7, n / 4, n / 4 + 1, n / 2, 2 * n }) |different| for ([_]usize{ 1, 3 }) |sources| for ([_]?f64{ null, 0.01 }) |filter| {
        errdefer std.debug.print("{d} different texts from {d} sources, filter {any}\n", .{ different, sources, filter });
        const stay = different <= n / 4 and filter == null;
        const file: File = .{
            .out_schema = &.{.{ .name = "s", .meaning = .text, .nullable = true }},
            .elements = &.{elem},
            .leaves = &.{.{ .slot = 0, .element = 0, .path = &.{"s"}, .nullable = true }},
            .options = .{ .cuts = .{ .rows = n }, .bloom_fpp = &.{filter} },
        };
        // Each source has a dictionary of its own, with every text once.
        var chunks: [3][]const u8 = undefined;
        // A third of the rows doesn't have quite as many.
        const some_missing = sources == 3 and different == n / 4 + 1;
        for (&chunks, 0..) |*chunk, way| {
            var all: [3]Rows = undefined;
            for (all[0..sources]) |*rows| rows.* = try .init(t.allocator, file);
            defer for (all[0..sources]) |*rows| rows.deinit();
            for (all[0..sources], 0..) |*rows, source| {
                const texts = try a.alloc([]const u8, different);
                for (texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(a, "text {d}", .{(i + 11 * source) % different});
                const lanes = n / sources;
                const codes = try a.alloc(u32, lanes);
                const by_row = try a.alloc([]const u8, lanes);
                const valid = try a.alloc(u64, (lanes + 63) / 64);
                @memset(valid, 0);
                for (codes, by_row, 0..) |*code, *text, lane| {
                    code.* = @intCast(lane * 7919 % different);
                    text.* = texts[code.*];
                    if (lane % 9 != 4) valid[lane / 64] |= @as(u64, 1) << @intCast(lane % 64);
                }
                var from: usize = 0;
                try t.expectEqual(@as(Rows.Filled, if (sources == 1) .full else .all_in), try rows.fill(.{ .len = lanes, .columns = &.{.{
                    .valid = valid,
                    .data = if (way == 0) .{ .bytes = by_row } else .{ .dictionary = .{ .values = .{ .bytes = texts }, .codes = codes } },
                }} }, &from));
                if (!some_missing) try t.expectEqual(way > 0 and stay, rows.columns[0].coded != null);
            }
            // Side by side, or all taken in by one more, with an odd row left out at each end.
            var together: Rows = try .init(t.allocator, file);
            defer together.deinit();
            var parts: [3]Part = undefined;
            for (all[0..sources], parts[0..sources]) |*rows, *part| {
                part.* = .{ .rows = rows, .from = 1, .to = rows.len - 1 };
                if (way == 2) try together.add(rows, 1, rows.len - 1);
            }
            const from: []const Part = if (way == 2) &.{.{ .rows = &together, .from = 0, .to = together.len }} else parts[0..sources];
            const values = try encodable(a, from, 0);
            if (!some_missing) try t.expectEqual(way > 0 and stay, values.string.codes != null);
            var bits: u64 = 0;
            for (from) |part| bits += part.rows.before(part.to) - part.rows.before(part.from);
            const made = try file.encode(a, a, 0, values);
            const bytes = if (made.segments.len == 0) made.bytes else try std.mem.concat(a, u8, made.segments);
            try t.expectEqual(@as(usize, @intCast(made.meta.total_compressed_size)), bytes.len);
            if (filter != null) try t.expect(made.bloom.len > 0);
            chunk.* = try std.fmt.allocPrint(a, "{d} {any} {s} {s}", .{ bits, made.meta.encodings, bytes, made.bloom });
        }
        try t.expectEqualStrings(chunks[0], chunks[1]);
        try t.expectEqualStrings(chunks[0], chunks[2]);
    };
}
