//! Arrow: rows as batches of columns, for libzpq's streams and for `--format arrow`.
//!
//! A batch has the buffers of its columns as Arrow defines them, so a file or a stream takes them as they are.
const std = @import("std");
const C = @import("../contract.zig");
const frames = @import("frames.zig");
const flat_names = @import("flat_names.zig");
const Recheck = @import("recheck.zig").Recheck;
const dec_sum = @import("../../core/dec_sum.zig");
const float_list = @import("../../core/float_list.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Allocator = std.mem.Allocator;

/// A batch ends with this many rows, or with the row that brings it to this many bytes. So where it ends follows from
/// the rows alone, and an answer has the same bytes for every number of workers and every limit, however the rows came.
/// The bytes are those of the values, their texts and a bit each, without what aligns them.
pub const batch_rows = 64 << 10;
pub const batch_bytes = 1 << 20;

pub const Batch = struct {
    rows: usize,
    columns: []const Part,

    /// What Arrow recommends that a buffer begins at a multiple of, wherever it is copied to.
    pub const alignment = 64;
    pub const Child = struct {
        length: usize,
        nulls: usize,
        buffers: [3][]const u8,
        /// Two for fixed-width child elements, three for texts.
        count: usize,
    };
    pub const Part = struct {
        nulls: usize,
        /// Which rows have a value (empty if all do), the values, and for texts the bytes, with where each one ends as the
        /// values.
        buffers: [3][]const u8,
        /// Two, or three for texts.
        count: usize,
        child: ?Child = null,
    };

    /// The same rows are always the same batches with the same buffers.
    fn addTo(batch: Batch, hash: anytype) void {
        hash.update(std.mem.asBytes(&batch.rows));
        for (batch.columns) |part| {
            hashBuffers(hash, part.buffers[0..part.count]);
            if (part.child) |ch| {
                hash.update(std.mem.asBytes(&ch.length));
                hashBuffers(hash, ch.buffers[0..ch.count]);
            }
        }
    }

    fn hashBuffers(hash: anytype, buffers: []const []const u8) void {
        for (buffers) |buffer| {
            hash.update(std.mem.asBytes(&buffer.len));
            hash.update(buffer);
        }
    }
};

/// How Arrow writes this type in a few letters.
pub fn format(a: Allocator, meaning: C.Meaning) ![:0]const u8 {
    const fixed: [:0]const u8 = switch (meaning) {
        .boolean => "b",
        .null_only => "i",
        .int => |i| switch (i.bits) {
            8 => if (i.signed) "c" else "C",
            16 => if (i.signed) "s" else "S",
            32 => if (i.signed) "i" else "I",
            64 => if (i.signed) "l" else "L",
            else => "l", // a sum, which is 64 bits wide wherever it is written with a type
        },
        .float => |width| switch (width) {
            .f16 => return error.ArrowLogicalTypeNotSupported,
            .f32 => "f",
            .f64 => "g",
        },
        .decimal => |d| return std.fmt.allocPrintSentinel(a, "d:{d},{d}", .{ d.precision, d.scale }, 0),
        .date => "tdD",
        .time => |clock| switch (clock.unit) {
            .millis => "ttm",
            .micros => "ttu",
            .nanos => "ttn",
        },
        .timestamp => |clock| switch (clock.unit) {
            .millis => if (clock.utc) "tsm:UTC" else "tsm:",
            .micros => if (clock.utc) "tsu:UTC" else "tsu:",
            .nanos => if (clock.utc) "tsn:UTC" else "tsn:",
        },
        .int96 => "tsn:UTC",
        .text, .json => "u",
        .binary, .uuid => "z",
        .interval => return error.ArrowLogicalTypeNotSupported,
        .float_list => "+l",
    };
    return a.dupeSentinel(u8, fixed, 0);
}

pub fn childFormat(meaning: C.Meaning) ?[:0]const u8 {
    return switch (meaning) {
        .float_list => |elem| switch (elem) { .f16 => "e", .f32 => "f", .f64 => "g" },
        else => null,
    };
}

/// How a value lies in the buffer of values. A text has its end there.
pub const Cell = enum {
    bit,
    i8,
    u8,
    i16,
    u16,
    i32,
    u32,
    i64,
    u64,
    i128,
    f32,
    f64,
    text,
    list,

    pub fn of(meaning: C.Meaning) Cell {
        return switch (meaning) {
            .boolean => .bit,
            .null_only, .date => .i32,
            .int => |i| switch (i.bits) {
                8 => if (i.signed) .i8 else .u8,
                16 => if (i.signed) .i16 else .u16,
                32 => if (i.signed) .i32 else .u32,
                else => if (i.signed) .i64 else .u64,
            },
            .float => |size| if (size == .f64) .f64 else .f32,
            .decimal => .i128,
            .time => |clock| if (clock.unit == .millis) .i32 else .i64,
            .timestamp, .int96 => .i64,
            .text, .json, .binary, .uuid, .interval => .text,
            .float_list => .list,
        };
    }

    pub fn Type(comptime cell: Cell) type {
        return switch (cell) {
            .bit => unreachable,
            .i8 => i8,
            .u8 => u8,
            .i16 => i16,
            .u16 => u16,
            .i32, .text, .list => i32,
            .u32 => u32,
            .i64 => i64,
            .u64 => u64,
            .i128 => i128,
            .f32 => f32,
            .f64 => f64,
        };
    }

    fn width(cell: Cell) usize {
        return switch (cell) {
            .bit => unreachable,
            inline else => |known| @sizeOf(known.Type()),
        };
    }
};

/// The columns of a stream, and where a tile has their values.
pub const Columns = struct {
    fields: C.Schema,
    /// The slot of each column. Null if every slot of a tile is a column, in this order.
    slots: ?[]const usize = null,
    /// How many slots a tile has.
    width: usize,

    pub fn all(schema: C.Schema) Columns {
        return .{ .fields = schema, .width = schema.len };
    }

    /// `shape` is the answer's (`Bound.shape`): an `avg_state` is two columns here.
    pub fn of(arena: Allocator, schema: C.Schema, shape: ?[]const C.Bound.Shape, diag: ?*Diag) !Columns {
        try flat_names.check(diag, shape);
        var fields: std.ArrayList(C.Field) = .empty;
        var slots: std.ArrayList(usize) = .empty;
        for (shape orelse return .all(schema)) |one| switch (one.is) {
            .column => |column| {
                try fields.append(arena, schema[column.slot]);
                try slots.append(arena, column.slot);
            },
            .avg_state => |state| {
                try fields.appendSlice(arena, &try one.pair(arena));
                try slots.appendSlice(arena, &.{ state.sum, state.count });
            },
            .group => return error.SchemaMismatch,
        };
        return .{ .fields = fields.items, .slots = slots.items, .width = schema.len };
    }

    fn in(columns: Columns, tile: C.Tile, at: usize) C.Column {
        return tile.columns[if (columns.slots) |slots| slots[at] else at];
    }
};

/// Rows on their way into a batch, a run of them at a time. The next column gets its values once the one before has its.
pub const Rows = struct {
    allocator: Allocator,
    of: Of,
    rows: usize = 0,
    /// The bits that say when a batch ends (`batch_bytes`).
    weight: u64 = 0,
    columns: []Column = &.{},
    parts: []Batch.Part = &.{},
    batch: Batch = undefined,

    pub const name = "arrow";
    pub const Of = Columns;
    const run = 1024;
    const Words = [run / 64]u64;
    /// A worker's part of a batch has this many bytes, however little memory there is.
    const least = C.Lease.least_bytes;

    const Column = struct {
        /// Which rows have a value. No bits at all as long as every one does.
        there: Bits = .{},
        /// For a text where it ends, after a 0 for where the first begins.
        values: std.array_list.Aligned(u8, .of(i128)) = .empty,
        /// The values, if those are bits.
        bits: Bits = .{},
        texts: std.ArrayList(u8) = .empty,

        fn more(own: *Column, comptime T: type, a: Allocator, n: usize) ![]T {
            const at = own.values.items.len;
            try own.values.resize(a, at + n * @sizeOf(T));
            return @alignCast(std.mem.bytesAsSlice(T, own.values.items[at..]));
        }

        fn moreEnds(own: *Column, a: Allocator, n: usize) ![]i32 {
            if (own.values.items.len > 0) return own.more(i32, a, n);
            const all = try own.more(i32, a, 1 + n);
            all[0] = 0;
            return all[1..];
        }
    };

    pub fn width(of: Columns) usize {
        return of.width;
    }

    pub fn init(a: Allocator, of: Columns) Rows {
        return .{ .allocator = a, .of = of };
    }

    pub fn deinit(r: *Rows) void {
        const a = r.allocator;
        for (r.columns) |*own| {
            own.there.words.deinit(a);
            own.values.deinit(a);
            own.bits.words.deinit(a);
            own.texts.deinit(a);
        }
        a.free(r.columns);
        a.free(r.parts);
    }

    pub fn clear(r: *Rows) void {
        r.rows = 0;
        r.weight = 0;
        for (r.columns) |*own| {
            own.there.words.clearRetainingCapacity();
            own.values.clearRetainingCapacity();
            own.bits.words.clearRetainingCapacity();
            own.texts.clearRetainingCapacity();
        }
    }

    pub fn fill(r: *Rows, tile: C.Tile, from: usize, enough: usize) frames.Filled {
        var lane = from;
        while (lane < tile.len) {
            if (r.isFull(enough)) return .{ .lane = lane, .why = .enough };
            lane = r.take(tile, lane, enough, null) catch |err|
                return .{ .lane = lane, .why = if (err == error.BatchFull) .enough else .refused };
        }
        return .{ .lane = lane, .why = .end };
    }

    fn isFull(r: *const Rows, enough: usize) bool {
        return r.rows == batch_rows or r.weight >= 8 * @as(u64, @max(enough, least));
    }

    /// Takes a run of rows from the lane `from` on, and says where it ended. If it fails, it has taken none.
    fn take(r: *Rows, tile: C.Tile, from: usize, enough: usize, diag: ?*Diag) !usize {
        const fields = r.of.fields;
        try r.begin();
        var buffer: [run]u32 = undefined;
        const most = @min(run, batch_rows - r.rows);
        var n: usize = 0;
        var end = from;
        while (end < tile.len and n < most) : (end += 1) {
            buffer[n] = @intCast(end);
            n += @intFromBool(C.isSet(tile.keep, end));
        }
        const lanes, const weight = try r.fitting(tile, buffer[0..n], enough, diag);
        if (lanes.len < n) end = buffer[lanes.len];
        errdefer r.cut();
        for (r.columns, fields, 0..) |*own, field, i|
            r.takeColumn(own, r.of.in(tile, i), field.meaning, .of(field.meaning), lanes) catch |err|
                return if (err == error.OutOfMemory) err else blame(diag, field, err);
        r.rows += lanes.len;
        r.weight += weight;
        return end;
    }

    fn varScale(meaning: C.Meaning) ?usize {
        return switch (meaning) {
            .float_list => |fl| float_list.elemWidth(fl),
            else => if (Cell.of(meaning) == .text) 1 else null,
        };
    }

    /// Those of `lanes`, from the first on, with which there are `enough` bytes or all are in, and what they weigh. That
    /// is known before anything is copied: a dictionary takes little to say a long text a thousand times.
    fn fitting(r: *Rows, tile: C.Tile, lanes: []const u32, enough: usize, diag: ?*Diag) !struct { []const u32, u64 } {
        const fields = r.of.fields;
        const each = bitsOfRow(fields);
        var bytes: [run]u64 = undefined;
        @memset(bytes[0..lanes.len], 0);
        for (fields, 0..) |field, i| if (varScale(field.meaning) != null)
            addLengths(bytes[0..lanes.len], field.meaning, r.of.in(tile, i), lanes) catch |err|
                return blame(diag, field, err);
        const full = 8 * @as(u64, @max(enough, least)) - r.weight;
        var weight: u64 = 0;
        var n = for (bytes[0..lanes.len], 1..) |texts, k| {
            weight += each + 8 * texts;
            if (weight >= full) break k;
        } else lanes.len;
        if ((r.weight + weight) / 8 > most_text) for (r.columns, fields, 0..) |own, field, i| {
            if (varScale(field.meaning) == null) continue;
            const room = most_text - own.texts.items.len;
            n = @min(n, try itemsThatFit(field.meaning, r.of.in(tile, i), lanes[0..n], room));
            if (n == 0) return if (r.rows > 0) error.BatchFull else blame(diag, field, error.ArrowBinaryBatchTooLarge);
        };
        weight = each * n;
        for (bytes[0..n]) |texts| weight += 8 * texts;
        return .{ lanes[0..n], weight };
    }

    /// Where a text ends is an i32, so a batch can have no more of them in a column.
    const most_text = std.math.maxInt(i32);

    /// What a row weighs without the bytes of its texts.
    fn bitsOfRow(fields: C.Schema) u64 {
        var bits: u64 = 0;
        for (fields) |field| bits += 1 + switch (Cell.of(field.meaning)) {
            .bit => 1,
            else => |cell| 8 * cell.width(),
        };
        return bits;
    }

    /// Rows of a batch with the same columns.
    const Piece = struct { from: usize, rows: usize, weight: u64 };

    /// Those from `from` on that still belong into this batch.
    pub fn piece(r: *const Rows, batch: Batch, from: usize) Piece {
        const each = bitsOfRow(r.of.fields);
        // The first row with which it is full, found by halves, as more rows never weigh less.
        var rows: usize = 0;
        var most = @min(batch.rows - from, batch_rows - r.rows);
        while (rows < most) {
            const middle = rows + (most - rows) / 2;
            if (r.weight + r.weigh(batch, .{ from, middle }, each) < 8 * batch_bytes) rows = middle + 1 else most = middle;
        }
        // Only its text can be so long that it doesn't fit: those before it are fewer than `batch_bytes`.
        if (r.columns.len > 0) for (r.columns, r.of.fields, batch.columns) |own, field, part| {
            const sc = varScale(field.meaning) orelse continue;
            const ends = endsOf(part)[from..];
            if (own.texts.items.len + @as(usize, @intCast(ends[rows] - ends[0])) * sc > most_text) {
                rows -= 1;
                break;
            }
        };
        return .{ .from = from, .rows = rows, .weight = r.weigh(batch, .{ from, rows }, each) };
    }

    /// `each`: what a row weighs without the bytes of its texts.
    fn weigh(r: *const Rows, batch: Batch, some: struct { usize, usize }, each: u64) u64 {
        const from, const rows = some;
        var weight = each * rows;
        for (r.of.fields, batch.columns) |field, part| if (varScale(field.meaning)) |sc| {
            const ends = endsOf(part)[from..];
            weight += 8 * @as(u64, @intCast(ends[rows] - ends[0])) * sc;
        };
        return weight;
    }

    /// Takes them, or none if it fails.
    pub fn join(r: *Rows, batch: Batch, some: Piece) !void {
        const a = r.allocator;
        try r.begin();
        errdefer r.cut();
        for (r.columns, r.of.fields, batch.columns) |*own, field, part| {
            const there, const values, const texts = part.buffers;
            try own.there.appendFrom(a, r.rows, there, some.from, some.rows);
            const cell: Cell = .of(field.meaning);
            switch (cell) {
                .bit => try own.bits.append(a, r.rows, wordsOf(values), some.from, some.rows),
                .text, .list => {
                    const w: usize = if (cell == .list) float_list.elemWidth(field.meaning.float_list) else 1;
                    const ends = endsOf(part)[some.from..][0 .. some.rows + 1];
                    const c_from: usize = @intCast(ends[0]);
                    const c_len: usize = @intCast(ends[some.rows] - ends[0]);
                    const had = own.texts.items.len / w;
                    const before = @as(i32, @intCast(had)) - ends[0];
                    for (try own.moreEnds(a, some.rows), ends[1..]) |*to, end| to.* = before + end;
                    if (cell == .list) try own.bits.appendFrom(a, had, part.child.?.buffers[0], c_from, c_len);
                    const src = if (cell == .list) part.child.?.buffers[1] else texts;
                    try own.texts.appendSlice(a, src[c_from * w ..][0 .. c_len * w]);
                },
                else => try own.values.appendSlice(a, values[some.from * cell.width() ..][0 .. some.rows * cell.width()]),
            }
        }
        r.rows += some.rows;
        r.weight += some.weight;
    }

    /// The words that bits of a batch lie in, with zeros after them.
    fn wordsOf(bits: []const u8) []const u64 {
        return @alignCast(std.mem.bytesAsSlice(u64, bits.ptr[0..std.mem.alignForward(usize, bits.len, 8)]));
    }

    /// Where the texts of a column begin, and after the last one where it ends.
    fn endsOf(part: Batch.Part) []const i32 {
        return @alignCast(std.mem.bytesAsSlice(i32, part.buffers[1]));
    }

    fn begin(r: *Rows) !void {
        const n = r.of.fields.len;
        if (r.columns.len == n) return;
        const parts = try r.allocator.alloc(Batch.Part, n);
        errdefer r.allocator.free(parts);
        r.columns = try r.allocator.alloc(Column, n);
        @memset(r.columns, .{});
        r.parts = parts;
    }

    fn blame(diag: ?*Diag, field: C.Field, err: anytype) @TypeOf(err) {
        Diag.setColumn(diag, field.name);
        return err;
    }

    fn takeColumn(r: *Rows, own: *Column, column: C.Column, meaning: C.Meaning, cell: Cell, lanes: []const u32) !void {
        const a = r.allocator;
        var words: Words = undefined;
        if (column.valid.len > 0 or own.there.words.items.len > 0) {
            var values: usize = 0;
            for (0..wordsFor(lanes.len)) |k| {
                words[k] = 0;
                for (lanes[k * 64 ..][0..@min(64, lanes.len - k * 64)], 0..) |lane, i|
                    words[k] |= @as(u64, @intFromBool(C.isSet(column.valid, lane))) << @intCast(i);
                values += @popCount(words[k]);
            }
            if (values < lanes.len and own.there.words.items.len == 0) try own.there.ones(a, r.rows);
            if (values < lanes.len or own.there.words.items.len > 0) try own.there.append(a, r.rows, &words, 0, lanes.len);
        }
        switch (cell) {
            .bit => {
                for (0..wordsFor(lanes.len)) |k| {
                    words[k] = 0;
                    for (lanes[k * 64 ..][0..@min(64, lanes.len - k * 64)], 0..) |lane, i| {
                        const set = C.isSet(column.valid, lane) and try valueAt(.boolean, column, lane);
                        words[k] |= @as(u64, @intFromBool(set)) << @intCast(i);
                    }
                }
                try own.bits.append(a, r.rows, &words, 0, lanes.len);
            },
            .text => {
                const ends = try own.moreEnds(a, lanes.len);
                // If they are more than all that is there, they get no more than they need.
                var bytes: usize = 0;
                for (lanes) |lane| bytes += if (C.isSet(column.valid, lane)) (try valueAt(.bytes, column, lane)).len else 0;
                if (bytes > @max(least, own.texts.items.len)) try own.texts.ensureTotalCapacityPrecise(a, own.texts.items.len + bytes);
                for (lanes, ends) |lane, *end| {
                    if (C.isSet(column.valid, lane)) {
                        const text = try valueAt(.bytes, column, lane);
                        if ((meaning == .text or meaning == .json) and !std.unicode.utf8ValidateSlice(text)) return error.InvalidUtf8;
                        try own.texts.appendSlice(a, text);
                    }
                    end.* = @intCast(own.texts.items.len);
                }
            },
            .list => {
                const fl = meaning.float_list;
                const w = float_list.elemWidth(fl);
                var count = own.texts.items.len / w;
                const ends = try own.moreEnds(a, lanes.len);
                for (lanes, ends) |lane, *end| {
                    if (C.isSet(column.valid, lane)) {
                        const v = try float_list.parse(fl, try valueAt(.bytes, column, lane));
                        if (v.valid) |vb| {
                            if (own.bits.words.items.len == 0) try own.bits.ones(a, count);
                            try own.bits.appendBytes(a, count, vb, v.len);
                        } else if (own.bits.words.items.len > 0) {
                            try own.bits.append(a, count, null, 0, v.len);
                        }
                        try own.texts.appendSlice(a, v.values);
                        count += v.len;
                    }
                    end.* = @intCast(count);
                }
            },
            inline else => |known| {
                const To = known.Type();
                const out = try own.more(To, a, lanes.len);
                if (meaning == .null_only) return @memset(out, 0);
                if (known == .i128 and holdsBytes(column)) return sums(out, column, lanes);
                const all_fit = switch (column.data) {
                    inline .int, .wide, .double => |values| numbers(To, out, values, null, column.valid, lanes),
                    .dictionary => |d| switch (d.values) {
                        inline .int, .wide, .double => |values| numbers(To, out, values, d.codes, column.valid, lanes),
                        else => error.SchemaMismatch,
                    },
                    .omitted => error.ColumnNotRead,
                    else => error.SchemaMismatch,
                };
                if (!try all_fit) return switch (meaning) {
                    .int96 => error.Int96OutOfRange,
                    .int => |i| if (i.bits > 64) error.AggIntTooWide else error.Overflow,
                    else => error.Overflow,
                };
            },
        }
    }

    /// Without what some columns have beyond the rows that all of them have. Then every column is as it was: one in which
    /// only rows that are gone had no value says nothing any more about who has one.
    fn cut(r: *Rows) void {
        for (r.columns, r.of.fields) |*own, field| {
            const cell: Cell = .of(field.meaning);
            own.there.trim(r.rows);
            if (cell == .bit) {
                own.bits.cut(r.rows);
                continue;
            }
            const varlen = cell == .text or cell == .list;
            const values = if (varlen and r.rows > 0) r.rows + 1 else r.rows;
            own.values.shrinkRetainingCapacity(@min(own.values.items.len, values * cell.width()));
            if (!varlen) continue;
            const ends = std.mem.bytesAsSlice(i32, own.values.items);
            const end: usize = if (ends.len > 0) @intCast(ends[ends.len - 1]) else 0;
            own.texts.shrinkRetainingCapacity(end * varScale(field.meaning).?);
            if (cell == .list) own.bits.trim(end);
        }
    }

    pub fn frame(r: *Rows) C.Frame {
        r.batch = r.lend();
        return .{ .rows = r.rows, .format = name, .metadata = &r.batch, .retain = retain };
    }

    /// There have to be some.
    pub fn lend(r: *Rows) Batch {
        for (r.columns, r.of.fields, r.parts) |own, field, *part| {
            const cell: Cell = .of(field.meaning);
            const there = std.mem.sliceAsBytes(own.there.words.items);
            const child: ?Batch.Child = if (cell == .list) ch: {
                const elems = own.texts.items.len / float_list.elemWidth(field.meaning.float_list);
                const c_nulls = own.bits.zeros(elems);
                const c_there = std.mem.sliceAsBytes(own.bits.words.items);
                break :ch .{ .length = elems, .nulls = c_nulls, .count = 2, .buffers = .{
                    if (c_nulls > 0) c_there[0..bytesFor(elems)] else "",
                    own.texts.items,
                    "",
                } };
            } else null;
            part.* = .{ .nulls = own.there.zeros(r.rows), .count = if (cell == .text) 3 else 2, .buffers = .{
                if (there.len > 0) there[0..bytesFor(r.rows)] else "",
                if (cell == .bit) std.mem.sliceAsBytes(own.bits.words.items)[0..bytesFor(r.rows)] else own.values.items,
                if (cell == .text) own.texts.items else "",
            }, .child = child };
        }
        return .{ .rows = r.rows, .columns = r.parts };
    }
};

fn dupeAligned(a: Allocator, buffer: []const u8) ![]const u8 {
    // Bits are read in words, and what is after the last one is 0 there.
    const own = try a.alignedAlloc(u8, .of(i128), std.mem.alignForward(usize, buffer.len, 8));
    @memcpy(own[0..buffer.len], buffer);
    @memset(own[buffer.len..], 0);
    return own[0..buffer.len];
}

fn retain(frame: C.Frame, a: Allocator) !C.Frame {
    const batch: *const Batch = @ptrCast(@alignCast(frame.metadata.?));
    const columns = try a.dupe(Batch.Part, batch.columns);
    for (columns) |*part| {
        for (part.buffers[0..part.count]) |*buffer| buffer.* = try dupeAligned(a, buffer.*);
        if (part.child) |*ch| for (ch.buffers[0..ch.count]) |*buffer| {
            buffer.* = try dupeAligned(a, buffer.*);
        };
    }
    const own = try a.create(Batch);
    own.* = .{ .rows = batch.rows, .columns = columns };
    var kept = frame;
    kept.metadata = own;
    return kept;
}

/// One bit for each row, the first in the lowest. What comes after the last row is 0.
const Bits = struct {
    words: std.ArrayList(u64) = .empty,

    fn ones(b: *Bits, a: Allocator, rows: usize) !void {
        try b.words.appendNTimes(a, ~@as(u64, 0), wordsFor(rows));
        b.cut(rows);
    }

    /// `n` more bits after the first `rows`: those of `more` from `from` on, or ones.
    fn append(b: *Bits, a: Allocator, rows: usize, more: ?[]const u64, from: usize, n: usize) !void {
        const before = b.words.items.len;
        try b.words.appendNTimes(a, 0, wordsFor(rows + n) - before);
        const words = b.words.items;
        const shift: u6 = @intCast(rows % 64);
        for (0..wordsFor(n), rows / 64..) |i, k| {
            const word = if (more) |bits| wordAt(bits, from + i * 64) else ~@as(u64, 0);
            words[k] |= word << shift;
            if (shift > 0 and k + 1 < words.len) words[k + 1] |= word >> @intCast(64 - @as(u7, shift));
        }
        b.cut(rows + n);
    }

    fn appendBytes(b: *Bits, a: Allocator, rows: usize, src: []const u8, n: usize) !void {
        var off: usize = 0;
        while (off < n) : (off += 64) {
            const take = @min(8, src.len - off / 8);
            var word: u64 = 0;
            @memcpy(std.mem.asBytes(&word)[0..take], src[off / 8 ..][0..take]);
            try b.append(a, rows + off, &.{std.mem.littleToNative(u64, word)}, 0, @min(64, n - off));
        }
    }

    fn appendFrom(b: *Bits, a: Allocator, had: usize, src: []const u8, from: usize, n: usize) !void {
        const nulls = src.len > 0 and !allSet(Rows.wordsOf(src), from, n);
        if (!nulls and b.words.items.len == 0) return;
        if (b.words.items.len == 0) try b.ones(a, had);
        try b.append(a, had, if (nulls) Rows.wordsOf(src) else null, from, n);
    }

    fn trim(b: *Bits, rows: usize) void {
        b.cut(rows);
        if (b.zeros(rows) == 0) b.words.clearRetainingCapacity();
    }

    fn cut(b: *Bits, rows: usize) void {
        b.words.shrinkRetainingCapacity(@min(b.words.items.len, wordsFor(rows)));
        if (rows % 64 > 0 and b.words.items.len == wordsFor(rows))
            b.words.items[rows / 64] &= (@as(u64, 1) << @intCast(rows % 64)) - 1;
    }

    fn zeros(b: Bits, rows: usize) usize {
        if (b.words.items.len == 0) return 0;
        var set: usize = 0;
        for (b.words.items) |word| set += @popCount(word);
        return rows - set;
    }
};

/// The 64 bits from `at` on, with zeros after the last one.
fn wordAt(words: []const u64, at: usize) u64 {
    const shift: u6 = @intCast(at % 64);
    const low = words[at / 64] >> shift;
    if (shift == 0 or at / 64 + 1 == words.len) return low;
    return low | words[at / 64 + 1] << @intCast(64 - @as(u7, shift));
}

fn allSet(words: []const u64, from: usize, n: usize) bool {
    var at: usize = 0;
    while (at < n) : (at += 64) {
        const rest = n - at;
        const want = if (rest < 64) (@as(u64, 1) << @intCast(rest)) - 1 else ~@as(u64, 0);
        if (wordAt(words, from + at) & want != want) return false;
    }
    return true;
}

pub fn wordsFor(bits: usize) usize {
    return std.math.divCeil(usize, bits, 64) catch unreachable;
}

fn bytesFor(bits: usize) usize {
    return std.math.divCeil(usize, bits, 8) catch unreachable;
}

/// The value of a lane that has one.
fn valueAt(comptime lane: C.Lane, column: C.Column, at: usize) !std.meta.Elem(@FieldType(C.Plain, @tagName(lane))) {
    return switch (column.data) {
        .dictionary => |d| if (d.values == lane) @field(d.values, @tagName(lane))[d.codes[at]] else error.SchemaMismatch,
        .omitted => error.ColumnNotRead,
        inline else => |values, tag| if (comptime std.mem.eql(u8, @tagName(tag), @tagName(lane))) values[at] else error.SchemaMismatch,
    };
}

fn holdsBytes(column: C.Column) bool {
    return switch (column.data) {
        .dictionary => |d| d.values == .bytes,
        else => |data| data == .bytes,
    };
}

/// The sums of an `avg_state` over a DECIMAL, which come in 24 bytes because they may get larger than a DECIMAL can be
/// before they are done (`Shape.is.avg_state`).
fn sums(out: anytype, column: C.Column, lanes: []const u32) !void {
    for (out, lanes) |*to, lane|
        to.* = if (C.isSet(column.valid, lane)) @intCast(try dec_sum.fit38(try dec_sum.readI192Le(try valueAt(.bytes, column, lane)))) else 0;
}

fn byteLen(meaning: C.Meaning, raw: []const u8) !usize {
    return switch (meaning) {
        .float_list => |fl| (try float_list.parse(fl, raw)).len * float_list.elemWidth(fl),
        else => raw.len,
    };
}

fn addLengths(bytes: []u64, meaning: C.Meaning, column: C.Column, lanes: []const u32) !void {
    for (bytes, lanes) |*sum, lane| if (C.isSet(column.valid, lane)) {
        sum.* += try byteLen(meaning, try valueAt(.bytes, column, lane));
    };
}

pub fn itemsThatFit(meaning: C.Meaning, column: C.Column, lanes: []const u32, room: usize) !usize {
    var left = room;
    for (lanes, 0..) |lane, i| if (C.isSet(column.valid, lane)) {
        const len = try byteLen(meaning, try valueAt(.bytes, column, lane));
        if (len > left) return i;
        left -= len;
    };
    return lanes.len;
}

/// Numbers in the width that Arrow has for them, and 0 where there is none. False if one doesn't fit into it.
fn numbers(comptime To: type, out: []To, values: anytype, codes: ?[]const u32, valid: []const u64, lanes: []const u32) !bool {
    const From = std.meta.Elem(@TypeOf(values));
    if (comptime (@typeInfo(From) == .float) != (@typeInfo(To) == .float)) return error.SchemaMismatch;
    var lost = false;
    if (codes) |code| {
        for (out, lanes) |*to, lane| {
            const value = if (C.isSet(valid, lane)) values[code[lane]] else 0;
            to.* = narrow(To, value);
            lost = lost or !holds(to.*, value);
        }
    } else if (valid.len == 0 and lanes.len > 0 and lanes[lanes.len - 1] - lanes[0] == lanes.len - 1) {
        for (out, values[lanes[0]..][0..lanes.len]) |*to, value| {
            to.* = narrow(To, value);
            lost = lost or !holds(to.*, value);
        }
    } else {
        for (out, lanes) |*to, lane| {
            const value = if (C.isSet(valid, lane)) values[lane] else 0;
            to.* = narrow(To, value);
            lost = lost or !holds(to.*, value);
        }
    }
    return !lost;
}

fn narrow(comptime To: type, value: anytype) To {
    if (@typeInfo(To) == .float) return @floatCast(value);
    if (@bitSizeOf(To) > @bitSizeOf(@TypeOf(value))) return value;
    return @bitCast(@as(@Int(.signed, @bitSizeOf(To)), @truncate(value)));
}

/// A FLOAT was one before it became the DOUBLE in the tile, so nothing of it is lost.
fn holds(to: anytype, value: anytype) bool {
    if (@typeInfo(@TypeOf(to)) == .float) return true;
    return @as(if (@bitSizeOf(@TypeOf(to)) < 64) @TypeOf(value) else i128, to) == value;
}

/// Gets the columns of an answer and then its batches in their order, each only lent. Before the first batch or the end
/// of the answer it gets nothing: a query that fails until then has no answer at all.
pub const Out = struct {
    ctx: *anyopaque,
    schema: *const fn (*anyopaque, C.Schema) anyerror!void,
    batch: *const fn (*anyopaque, Batch) anyerror!void,
};

/// Hands on batches of rows. All that it holds comes from the attempt at hand and counts there. What isn't a batch yet
/// when that fails is dropped, and the next one makes it again.
pub const Sink = struct {
    columns: Columns,
    out: Out,
    diag: ?*Diag,
    rows: Rows,
    begun: bool = false,
    /// How many rows are out. Null if a batch may be out in part.
    given: ?u64 = 0,
    /// For sources that nobody can tell from others: see `.rechecked` in the contract. It counts rows.
    recheck: ?Recheck = null,

    pub fn init(columns: Columns, out: Out, diag: ?*Diag) Sink {
        return .{ .columns = columns, .out = out, .diag = diag, .rows = .init(.failing, columns) };
    }

    pub fn sink(s: *Sink) C.Sink {
        const mode: C.Sink.Mode = if (s.recheck != null) .rechecked else .resumable;
        return .{ .ctx = s, .mode = mode, .begin = begin, .encode = encode, .write = write, .resumeAt = resumeAt, .commit = commit, .abort = abort };
    }

    fn begin(ctx: *anyopaque, lease: C.Lease) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        s.rows = .init(lease.allocator, s.columns);
        if (s.recheck) |*r| r.begin();
    }

    fn write(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        switch (offer) {
            .tile => |tile| {
                if (tile.columns.len != s.columns.width) return error.SchemaMismatch;
                var lane: usize = 0;
                while (true) {
                    const filled = s.rows.fill(tile, lane, batch_bytes);
                    lane = filled.lane;
                    switch (filled.why) {
                        .end => return,
                        .enough => try s.handOn(),
                        .refused => lane = try s.rows.take(tile, lane, batch_bytes, s.diag), // which says why
                    }
                }
            },
            .frame => |frame| {
                if (!std.mem.eql(u8, frame.format, Rows.name)) return error.UnexpectedFrame;
                const batch: *const Batch = @ptrCast(@alignCast(frame.metadata.?));
                var from: usize = 0;
                while (from < batch.rows) {
                    if (s.rows.isFull(batch_bytes)) try s.handOn();
                    const some = s.rows.piece(batch.*, from);
                    from += some.rows;
                    // One that begins and ends where a batch does is one.
                    const whole = some.rows == batch.rows and s.rows.rows == 0 and
                        (some.rows == batch_rows or some.weight >= 8 * batch_bytes);
                    if (whole) try s.give(batch.*) else if (some.rows == 0) try s.handOn() else try s.rows.join(batch.*, some);
                }
            },
        }
    }

    fn resumeAt(ctx: *anyopaque) ?u64 {
        const s: *const Sink = @ptrCast(@alignCast(ctx));
        return s.given;
    }

    fn handOn(s: *Sink) !void {
        if (s.rows.rows == 0) return;
        try s.give(s.rows.lend());
        s.rows.clear();
    }

    fn give(s: *Sink, batch: Batch) !void {
        if (s.recheck) |*r| if (r.left() > 0) {
            batch.addTo(&r.again);
            return r.repeated(batch.rows);
        };
        const before = s.given.?;
        s.given = null;
        try s.start();
        try s.out.batch(s.out.ctx, batch);
        s.given = before + batch.rows;
        if (s.recheck) |*r| {
            batch.addTo(&r.sent);
            r.wrote(batch.rows);
        }
    }

    fn start(s: *Sink) !void {
        if (s.begun) return;
        try s.out.schema(s.out.ctx, s.columns.fields);
        s.begun = true;
    }

    fn commit(ctx: *anyopaque) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        try s.handOn();
        if (s.recheck) |*r| try r.end();
        try s.start();
        abort(ctx);
    }

    /// The attempt gets its memory back.
    fn abort(ctx: *anyopaque) void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        s.rows.deinit();
        s.rows = .init(.failing, s.columns);
    }

    fn encode(ctx: *const anyopaque, lease: C.Lease, workers: usize) anyerror!C.RunningStep {
        const s: *const Sink = @ptrCast(@alignCast(ctx));
        return frames.start(Rows, s.columns, batch_bytes, lease, workers);
    }
};

test "arrow: numeric list columns split, join, retain, and roll back cut identically" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 4 rows: NULL, [], [null, 1.5], [2.0, -3.5]
    const f32_a = [_]f32{ 0.0, 1.5 };
    const f32_b = [_]f32{ 2.0, -3.5 };
    const f32_rows = [_][]const u8{
        "",
        "",
        try float_list.encodeNullable(a, 2, &.{0b10}, std.mem.sliceAsBytes(&f32_a)),
        std.mem.sliceAsBytes(&f32_b),
    };
    const f16_v = [_]f16{ -2.5, 4.0 };
    const f16_rows = [_][]const u8{ "", std.mem.sliceAsBytes(&f16_v), "", "" };
    const outer_valid = [_]u64{0b1110};
    const schema_fields = [_]C.Field{
        .{ .name = "v32", .meaning = .{ .float_list = .f32 }, .nullable = true },
        .{ .name = "v16", .meaning = .{ .float_list = .f16 }, .nullable = true },
    };
    const cols: Columns = .all(&schema_fields);
    const tile: C.Tile = .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .bytes = &f32_rows }, .valid = &outer_valid },
            .{ .data = .{ .bytes = &f16_rows }, .valid = &.{} },
        },
    };

    // Single batch from all 4 rows.
    var whole: Rows = .init(a, cols);
    defer whole.deinit();
    const f0 = whole.fill(tile, 0, batch_bytes);
    try t.expectEqual(@as(usize, 4), f0.lane);
    const want_frame = try retain(whole.frame(), a);
    const want_batch: *const Batch = @ptrCast(@alignCast(want_frame.metadata.?));

    // Split after 2 rows into two retained frames and join back; buffers must match bit-for-bit.
    var p1: Rows = .init(a, cols);
    defer p1.deinit();
    _ = try p1.take(tile, 0, 1, null);
    // Simulate a failed mid-row rollback via `cut()` on the joined buffer (keeps prior rows/child intact).
    var joined: Rows = .init(a, cols);
    defer joined.deinit();
    const left_half = try retain(whole.frame(), a);
    const lb: *const Batch = @ptrCast(@alignCast(left_half.metadata.?));
    try joined.join(lb.*, .{ .from = 0, .rows = 2, .weight = 0 });
    try joined.join(lb.*, .{ .from = 2, .rows = 2, .weight = 0 });
    const got = joined.lend();
    var h_want = std.hash.Wyhash.init(0);
    var h_got = std.hash.Wyhash.init(0);
    want_batch.addTo(&h_want);
    got.addTo(&h_got);
    try t.expectEqual(h_want.final(), h_got.final());
    try t.expectEqual(@as(usize, 1), got.columns[0].nulls);
    try t.expectEqual(@as(usize, 4), got.columns[0].child.?.length);
    try t.expectEqual(@as(usize, 1), got.columns[0].child.?.nulls);
    try t.expectEqual(@as(usize, 0), got.columns[1].child.?.nulls);
    try t.expectEqualStrings("", got.columns[1].child.?.buffers[0]);

    // Verify `cut()` keeps child validity & element bytes matching the committed rows.
    const saved_len = joined.columns[0].texts.items.len;
    try joined.columns[0].texts.appendSlice(a, std.mem.sliceAsBytes(&f32_b));
    try joined.columns[0].bits.append(a, 4, &.{0}, 0, 2);
    joined.cut();
    try t.expectEqual(saved_len, joined.columns[0].texts.items.len);
    try t.expectEqual(@as(usize, 1), joined.columns[0].bits.zeros(4));
}
