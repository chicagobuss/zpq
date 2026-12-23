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
pub const Encoded = @import("../../core/filter/eval.zig").Batch.Column;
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
    /// Where rows that are encoded are cut. `Cuts.under` puts in what the caller allows to be held.
    cuts: Cuts = .{},
    /// A copied chunk that gets another codec is recompressed in runs of pages, each of so many unpacked bytes or more.
    /// Less isn't worth handing to somebody else. It makes no difference to the file.
    recoded_at_once: usize = 1 << 20,
    /// Automatically write split-block Bloom filters on newly encoded, fully dictionary-encoded chunks.
    dictionary_bloom: bool = true,
    /// Explicit `--bloom-filter COL[:FPP]` probabilities by output leaf index (null where none requested).
    bloom_fpp: []const ?f64 = &.{},
};

/// What is settled of a file before its first row, for everybody who makes a part of it.
pub const File = struct {
    out_schema: C.Schema,
    elements: []const schema.SchemaElement,
    leaves: []const Leaf,
    options: Options,

    /// Column `n` of a row group. What this returns is in `kept`, and borrows nothing else but the file's schema.
    pub fn encode(file: File, scratch: Allocator, kept: Allocator, n: usize, values: Encoded) !encoder.EncodedColumn {
        const leaf = file.leaves[n];
        const plan = try encoder.plan(scratch, .{
            .values = values,
            .schema_elem = &file.elements[leaf.element],
            .path_in_schema = leaf.path,
            .in_optional_group = leaf.around.len > 0,
            .codec = file.options.codec orelse .SNAPPY,
            .zstd = file.options.zstd,
            .bloom_fpp = if (n < file.options.bloom_fpp.len) file.options.bloom_fpp[n] else null,
            .dictionary_bloom = file.options.dictionary_bloom,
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
            .half, .text => .string,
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
            .width = switch (elem.type orelse .BYTE_ARRAY) {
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
        for (c.values.string.items[from..to], from..) |text, row| {
            if (c.present(row)) sum += 8 * (4 + @as(u64, text.len));
        }
        return sum;
    }
};

/// Some rows, at most as many as one row group has.
pub const Rows = struct {
    allocator: Allocator,
    leaves: []const Leaf,
    cuts: Cuts,
    columns: []Column,
    /// The bytes of all text in there. Long ones are taken by themselves: with each block an arena takes half of all it
    /// has once more.
    text: std.heap.ArenaAllocator,
    longer: std.ArrayList([]u8) = .empty,
    len: usize = 0,
    /// What all values take, as `Cuts` counts them.
    bits: u64 = 0,
    /// The same for the rows before some of them, so that nobody has to go through all to find out where a group ends.
    marks: std.ArrayList(Mark) = .empty,

    const Mark = struct { rows: usize, bits: u64 };
    /// So many bytes of text that come at once are long.
    pub const long = 1 << 20;

    pub fn init(a: Allocator, file: File) !Rows {
        const columns = try a.alloc(Column, file.leaves.len);
        errdefer a.free(columns);
        for (columns, file.leaves) |*column, leaf| {
            const elem = &file.elements[leaf.element];
            const form: Form = if (leaf.avg_decimal_scale != null) .decimal_wide_24 else try .of(file.out_schema[leaf.slot], elem);
            column.* = .init(form, leaf.maxLevel(), elem);
        }
        return .{ .allocator = a, .leaves = file.leaves, .cuts = file.options.cuts, .columns = columns, .text = .init(a) };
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
        for (r.columns, other.columns) |*column, *its| {
            if (its.levels.items.len > 0)
                try r.takeLevels(column, its.levels.items[from..to])
            else if (column.levels.items.len > 0) {
                try r.room(&column.levels, to - from);
                column.levels.appendNTimesAssumeCapacity(column.most, to - from);
            }
            switch (column.values) {
                .string => |*list| try r.takeText(list, its.values.string.items[from..to]),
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
        const own = if (bytes < long) try r.text.allocator().alloc(u8, bytes) else own: {
            try r.longer.ensureUnusedCapacity(r.allocator, 1);
            r.longer.appendAssumeCapacity(try r.allocator.alloc(u8, bytes));
            break :own r.longer.items[r.longer.items.len - 1];
        };
        var at: usize = 0;
        for (values) |value| {
            @memcpy(own[at..][0..value.len], value);
            list.appendAssumeCapacity(own[at..][0..value.len]);
            at += value.len;
        }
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
            .text => {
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
    switch (first.values) {
        inline else => |list, tag| {
            const values = if (parts.len == 1) list.items[parts[0].from..parts[0].to] else together: {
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
