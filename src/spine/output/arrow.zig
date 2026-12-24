//! Arrow: rows as batches of columns, for libzpq's streams and for `--format arrow`.
//!
//! A batch is one piece of memory in which the buffers of its columns lie one after the other, each as Arrow defines
//! it. So a file takes it as it is, and a stream copies a column at a time.
const std = @import("std");
const C = @import("../contract.zig");
const frames = @import("frames.zig");
const flat_names = @import("flat_names.zig");
const dec_sum = @import("../../core/dec_sum.zig");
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
    body: []align(alignment) const u8,

    pub const alignment = 64;
    pub const Part = struct {
        nulls: usize,
        /// Where its buffers lie in the body: which rows have a value (empty if all do), the values, and for texts the
        /// bytes, with where each one ends as the values.
        buffers: [3]Span,
        /// Two, or three for texts.
        count: usize,
    };
    pub const Span = struct {
        at: usize = 0,
        len: usize = 0,

        pub fn of(span: Span, body: []align(alignment) const u8) []const u8 {
            return body[span.at..][0..span.len];
        }
    };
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
    };
    return a.dupeSentinel(u8, fixed, 0);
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
        };
    }

    pub fn Type(comptime cell: Cell) type {
        return switch (cell) {
            .bit => unreachable,
            .i8 => i8,
            .u8 => u8,
            .i16 => i16,
            .u16 => u16,
            .i32, .text => i32,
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
    /// The bytes of a batch with these rows.
    size: usize = 0,
    columns: []Column = &.{},
    parts: []Batch.Part = &.{},
    /// Always has room for the batch, so that lending it can't fail.
    body: Aligned(Batch.alignment) = .empty,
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
        values: Aligned(16) = .empty,
        /// The values, if those are bits.
        bits: Bits = .{},
        texts: std.ArrayList(u8) = .empty,

        fn lengths(own: Column, cell: Cell, rows: usize) [3]usize {
            return .{
                if (own.there.words.items.len > 0) bytesFor(rows) else 0,
                switch (cell) {
                    .bit => bytesFor(rows),
                    .text => (rows + 1) * cell.width(),
                    else => rows * cell.width(),
                },
                own.texts.items.len,
            };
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
        r.body.deinit(a);
    }

    pub fn clear(r: *Rows) void {
        r.rows = 0;
        r.weight = 0;
        r.size = 0;
        r.body.clearRetainingCapacity();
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
        try r.count(lanes.len);
        r.weight += weight;
        return end;
    }

    /// Those of `lanes`, from the first on, with which there are `enough` bytes or all are in, and what they weigh. That
    /// is known before anything is copied: a dictionary takes little to say a long text a thousand times.
    fn fitting(r: *Rows, tile: C.Tile, lanes: []const u32, enough: usize, diag: ?*Diag) !struct { []const u32, u64 } {
        const fields = r.of.fields;
        const each = bitsOfRow(fields);
        var bytes: [run]u64 = undefined;
        @memset(bytes[0..lanes.len], 0);
        for (fields, 0..) |field, i| if (Cell.of(field.meaning) == .text)
            addLengths(bytes[0..lanes.len], r.of.in(tile, i), lanes) catch |err| return blame(diag, field, err);
        const full = 8 * @as(u64, @max(enough, least)) - r.weight;
        var weight: u64 = 0;
        var n = for (bytes[0..lanes.len], 1..) |texts, k| {
            weight += each + 8 * texts;
            if (weight >= full) break k;
        } else lanes.len;
        if (r.size + weight / 8 > most_text) for (r.columns, fields, 0..) |own, field, i| if (Cell.of(field.meaning) == .text) {
            n = @min(n, try textsThatFit(r.of.in(tile, i), lanes[0..n], most_text - own.texts.items.len));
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
        if (r.columns.len > 0) for (r.columns, r.of.fields, batch.columns) |own, field, part| if (Cell.of(field.meaning) == .text) {
            const ends = endsOf(batch, part)[from..];
            if (own.texts.items.len + @as(usize, @intCast(ends[rows] - ends[0])) > most_text) {
                rows -= 1;
                break;
            }
        };
        return .{ .from = from, .rows = rows, .weight = r.weigh(batch, .{ from, rows }, each) };
    }

    fn weigh(r: *const Rows, batch: Batch, some: struct { usize, usize }, each: u64) u64 {
        const from, const rows = some;
        var weight = each * rows;
        for (r.of.fields, batch.columns) |field, part| if (Cell.of(field.meaning) == .text) {
            const ends = endsOf(batch, part)[from..];
            weight += 8 * @as(u64, @intCast(ends[rows] - ends[0]));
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
            const nulls = there.len > 0 and !allSet(wordsOf(batch, there), some.from, some.rows);
            if (nulls or own.there.words.items.len > 0) {
                if (own.there.words.items.len == 0) try own.there.ones(a, r.rows);
                try own.there.append(a, r.rows, if (nulls) wordsOf(batch, there) else null, some.from, some.rows);
            }
            const cell: Cell = .of(field.meaning);
            switch (cell) {
                .bit => try own.bits.append(a, r.rows, wordsOf(batch, values), some.from, some.rows),
                .text => {
                    const ends = endsOf(batch, part)[some.from..][0 .. some.rows + 1];
                    const before = @as(i32, @intCast(own.texts.items.len)) - ends[0];
                    for (try own.values.more(i32, a, some.rows), ends[1..]) |*to, end| to.* = before + end;
                    try own.texts.appendSlice(a, texts.of(batch.body)[@intCast(ends[0])..@intCast(ends[some.rows])]);
                },
                else => try own.values.list.appendSlice(a, values.of(batch.body)[some.from * cell.width() ..][0 .. some.rows * cell.width()]),
            }
        }
        try r.count(some.rows);
        r.weight += some.weight;
    }

    /// Bits of a batch. It is filled up with zeros after them.
    fn wordsOf(batch: Batch, span: Batch.Span) []const u64 {
        const bytes = batch.body[span.at..][0..std.mem.alignForward(usize, span.len, 8)];
        return @alignCast(std.mem.bytesAsSlice(u64, bytes));
    }

    /// Where the texts of a column begin, and after the last one where it ends.
    fn endsOf(batch: Batch, part: Batch.Part) []const i32 {
        const bytes: []align(4) const u8 = @alignCast(part.buffers[1].of(batch.body));
        return std.mem.bytesAsSlice(i32, bytes);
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

    /// Every column has so many more rows now.
    fn count(r: *Rows, more: usize) !void {
        var size: usize = 0;
        for (r.columns, r.of.fields) |own, field| for (own.lengths(.of(field.meaning), r.rows + more)) |len| {
            size += std.mem.alignForward(usize, len, Batch.alignment);
        };
        try r.body.list.ensureTotalCapacityPrecise(r.allocator, size);
        r.rows += more;
        r.size = size;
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
                const ends = try own.values.more(i32, a, lanes.len);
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
            inline else => |known| {
                const To = known.Type();
                const out = try own.values.more(To, a, lanes.len);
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

    /// Without what some columns have beyond the rows that all of them have. Then every column is as it was, which `size`
    /// relies on: one in which only rows that are gone had no value says nothing any more about who has one.
    fn cut(r: *Rows) void {
        for (r.columns, r.of.fields) |*own, field| {
            const cell: Cell = .of(field.meaning);
            own.there.cut(r.rows);
            if (own.there.zeros(r.rows) == 0) own.there.words.clearRetainingCapacity();
            own.bits.cut(r.rows);
            if (cell == .bit) continue;
            own.values.list.shrinkRetainingCapacity(@min(own.values.list.items.len, r.rows * cell.width()));
            if (cell != .text) continue;
            const ends = std.mem.bytesAsSlice(i32, own.values.list.items);
            own.texts.shrinkRetainingCapacity(if (ends.len > 0) @intCast(ends[ends.len - 1]) else 0);
        }
    }

    pub fn frame(r: *Rows) C.Frame {
        r.batch = r.lend();
        return .{ .rows = r.rows, .format = name, .metadata = &r.batch, .bytes = r.batch.body, .retain = retain };
    }

    pub fn lend(r: *Rows) Batch {
        r.body.list.items.len = r.size;
        const body = r.body.list.items;
        var end: usize = 0;
        for (r.columns, r.of.fields, r.parts) |*own, field, *part| {
            const cell: Cell = .of(field.meaning);
            const zero: i32 = 0;
            const from: [3][2][]const u8 = .{
                .{ "", std.mem.sliceAsBytes(own.there.words.items) },
                switch (cell) {
                    .bit => .{ "", std.mem.sliceAsBytes(own.bits.words.items) },
                    .text => .{ std.mem.asBytes(&zero), own.values.list.items },
                    else => .{ "", own.values.list.items },
                },
                .{ "", own.texts.items },
            };
            part.* = .{ .nulls = own.there.zeros(r.rows), .buffers = undefined, .count = if (cell == .text) 3 else 2 };
            for (own.lengths(cell, r.rows), from, &part.buffers) |len, bytes, *span| {
                span.* = .{ .at = end, .len = len };
                const to = body[end..][0..len];
                @memcpy(to[0..bytes[0].len], bytes[0]);
                @memcpy(to[bytes[0].len..], bytes[1][0 .. len - bytes[0].len]);
                end = std.mem.alignForward(usize, end + len, Batch.alignment);
                @memset(body[span.at + len .. end], 0);
            }
        }
        std.debug.assert(end == r.size);
        return .{ .rows = r.rows, .columns = r.parts, .body = body };
    }
};

fn retain(frame: C.Frame, a: Allocator) !C.Frame {
    const batch: *const Batch = @ptrCast(@alignCast(frame.metadata.?));
    const own = try a.create(Batch);
    own.* = .{
        .rows = batch.rows,
        .columns = try a.dupe(Batch.Part, batch.columns),
        .body = blk: {
            const body = try a.alignedAlloc(u8, .fromByteUnits(Batch.alignment), batch.body.len);
            @memcpy(body, batch.body);
            break :blk body;
        },
    };
    var kept = frame;
    kept.metadata = own;
    kept.bytes = own.body;
    return kept;
}

/// Bytes that values of up to `alignment` bytes can lie in.
fn Aligned(comptime alignment: usize) type {
    return struct {
        list: std.array_list.Aligned(u8, .fromByteUnits(alignment)),

        const Self = @This();
        const empty: Self = .{ .list = .empty };

        fn more(s: *Self, comptime T: type, a: Allocator, n: usize) ![]T {
            const at = s.list.items.len;
            try s.list.resize(a, at + n * @sizeOf(T));
            return @alignCast(std.mem.bytesAsSlice(T, s.list.items[at..]));
        }

        fn clearRetainingCapacity(s: *Self) void {
            s.list.clearRetainingCapacity();
        }

        fn deinit(s: *Self, a: Allocator) void {
            s.list.deinit(a);
        }
    };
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

fn addLengths(bytes: []u64, column: C.Column, lanes: []const u32) !void {
    for (bytes, lanes) |*sum, lane| if (C.isSet(column.valid, lane)) {
        sum.* += (try valueAt(.bytes, column, lane)).len;
    };
}

/// How many of the texts in `lanes`, from the first on, have at most `room` bytes together.
pub fn textsThatFit(column: C.Column, lanes: []const u32, room: usize) !usize {
    var left = room;
    for (lanes, 0..) |lane, i| if (C.isSet(column.valid, lane)) {
        const len = (try valueAt(.bytes, column, lane)).len;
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

    pub fn init(columns: Columns, out: Out, diag: ?*Diag) Sink {
        return .{ .columns = columns, .out = out, .diag = diag, .rows = .init(.failing, columns) };
    }

    pub fn sink(s: *Sink) C.Sink {
        return .{ .ctx = s, .begin = begin, .encode = encode, .write = write, .resumeAt = resumeAt, .commit = commit, .abort = abort };
    }

    fn begin(ctx: *anyopaque, lease: C.Lease) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        s.rows = .init(lease.allocator, s.columns);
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
        const before = s.given.?;
        s.given = null;
        try s.start();
        try s.out.batch(s.out.ctx, batch);
        s.given = before + batch.rows;
    }

    fn start(s: *Sink) !void {
        if (s.begun) return;
        try s.out.schema(s.out.ctx, s.columns.fields);
        s.begun = true;
    }

    fn commit(ctx: *anyopaque) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        try s.handOn();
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
