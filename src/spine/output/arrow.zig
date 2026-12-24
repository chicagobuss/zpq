//! Arrow: rows as batches of columns, for libzpq's streams and for `--format arrow`.
//!
//! A batch is one piece of memory in which the buffers of its columns lie one after the other, each as Arrow defines
//! it. So a file takes it as it is, and a stream copies a column at a time.
const std = @import("std");
const C = @import("../contract.zig");
const frames = @import("frames.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Allocator = std.mem.Allocator;

/// A batch ends with this many rows, or once it has this many bytes.
pub const batch_rows = 64 << 10;
pub const batch_bytes = 4 << 20;
/// Batches with up to an eighth of either are joined. Rows that the query held come in pieces of 1,024, and whoever
/// reads the answer has work with each batch.
const small = 8;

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
    pub fn of(arena: Allocator, schema: C.Schema, shape: ?[]const C.Bound.Shape) !Columns {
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
    /// A run may always bring this many bytes, however few make a batch.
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
            if (r.rows == batch_rows or (r.rows > 0 and r.size >= enough)) return .{ .lane = lane, .why = .enough };
            lane = r.take(tile, lane, enough, null) catch |err|
                return .{ .lane = lane, .why = if (err == error.BatchFull) .enough else .refused };
        }
        return .{ .lane = lane, .why = .end };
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
        const lanes = try r.fitting(tile, buffer[0..n], enough, diag);
        if (lanes.len < n) end = buffer[lanes.len];
        errdefer r.cut();
        for (r.columns, fields, 0..) |*own, field, i|
            r.takeColumn(own, r.of.in(tile, i), field.meaning, .of(field.meaning), lanes) catch |err|
                return if (err == error.OutOfMemory) err else blame(diag, field, err);
        try r.count(lanes.len);
        return end;
    }

    /// Those of `lanes`, from the first on, with which there are `enough` bytes or all are in. That is known before
    /// anything is copied: a dictionary takes little to say a long text a thousand times.
    fn fitting(r: *Rows, tile: C.Tile, lanes: []const u32, enough: usize, diag: ?*Diag) ![]const u32 {
        const fields = r.of.fields;
        var bits: u64 = 0;
        for (fields) |field| bits += 1 + switch (Cell.of(field.meaning)) {
            .bit => 1,
            else => |cell| 8 * cell.width(),
        };
        var bytes: [run]u64 = undefined;
        @memset(bytes[0..lanes.len], bits / 8);
        for (fields, 0..) |field, i| if (Cell.of(field.meaning) == .text)
            addLengths(bytes[0..lanes.len], r.of.in(tile, i), lanes) catch |err| return blame(diag, field, err);
        const room = @max(enough -| r.size, least);
        var sum: u64 = 0;
        var n = for (bytes[0..lanes.len], 1..) |more, k| {
            sum += more;
            if (sum >= room) break k;
        } else lanes.len;
        // Where a text ends is an i32, so a batch can have no more of them.
        const most = std.math.maxInt(i32);
        if (r.size + sum > most) for (r.columns, fields, 0..) |own, field, i| if (Cell.of(field.meaning) == .text) {
            n = @min(n, try textsThatFit(r.of.in(tile, i), lanes[0..n], most - own.texts.items.len));
            if (n == 0) return if (r.rows > 0) error.BatchFull else blame(diag, field, error.ArrowBinaryBatchTooLarge);
        };
        return lanes[0..n];
    }

    /// Takes all rows of a small batch with the same columns, or none if it fails.
    pub fn join(r: *Rows, batch: Batch) !void {
        const a = r.allocator;
        const all_there: [wordsFor(batch_rows / small)]u64 = comptime @splat(~@as(u64, 0));
        const rows = r.rows + batch.rows;
        try r.begin();
        errdefer r.cut();
        for (r.columns, r.of.fields, batch.columns) |*own, field, part| {
            const there, const values, const texts = part.buffers;
            if (there.len > 0 or own.there.words.items.len > 0) {
                if (own.there.words.items.len == 0) try own.there.ones(a, r.rows);
                try own.there.append(a, r.rows, if (there.len > 0) wordsOf(batch, there) else &all_there, batch.rows);
                own.there.cut(rows);
            }
            switch (Cell.of(field.meaning)) {
                .bit => try own.bits.append(a, r.rows, wordsOf(batch, values), batch.rows),
                .text => {
                    const before: i32 = @intCast(own.texts.items.len);
                    const ends: []align(4) const u8 = @alignCast(values.of(batch.body));
                    for (try own.values.more(i32, a, batch.rows), std.mem.bytesAsSlice(i32, ends)[1..]) |*to, end| to.* = before + end;
                    try own.texts.appendSlice(a, texts.of(batch.body));
                },
                else => try own.values.list.appendSlice(a, values.of(batch.body)),
            }
        }
        try r.count(batch.rows);
    }

    /// Bits of a batch. It is filled up with zeros after them.
    fn wordsOf(batch: Batch, span: Batch.Span) []const u64 {
        const bytes = batch.body[span.at..][0..std.mem.alignForward(usize, span.len, 8)];
        return @alignCast(std.mem.bytesAsSlice(u64, bytes));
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
            if (values < lanes.len or own.there.words.items.len > 0) try own.there.append(a, r.rows, &words, lanes.len);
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
                try own.bits.append(a, r.rows, &words, lanes.len);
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
    const own = try kept(batch.*, a);
    var held = frame;
    held.metadata = own;
    held.bytes = own.body;
    return held;
}

/// A copy, all of it from `a`, which is an arena.
fn kept(batch: Batch, a: Allocator) !*const Batch {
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
    return own;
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

    /// `n` more bits after the first `rows`.
    fn append(b: *Bits, a: Allocator, rows: usize, more: []const u64, n: usize) !void {
        const before = b.words.items.len;
        try b.words.appendNTimes(a, 0, wordsFor(rows + n) - before);
        const words = b.words.items;
        const shift: u6 = @intCast(rows % 64);
        for (more[0..wordsFor(n)], rows / 64..) |word, k| {
            words[k] |= word << shift;
            if (shift > 0 and k + 1 < words.len) words[k + 1] |= word >> @intCast(64 - @as(u7, shift));
        }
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

/// Hands on batches of rows. All that it holds comes from the attempt at hand and counts there. What is not yet a batch
/// when that ends goes out before the next one starts, so that this one has as much memory as if it were the only one.
pub const Sink = struct {
    columns: Columns,
    out: Out,
    diag: ?*Diag,
    rows: Rows,
    enough: usize = batch_bytes,
    begun: bool = false,
    /// How many rows of the last offer it has taken.
    taken: u64 = 0,
    /// Whoever gets the batches failed, and may have a part of one.
    broken: bool = false,
    /// Between two attempts the query holds nothing else, and this is in nobody's budget.
    between: std.heap.ArenaAllocator,
    left: union(enum) { nothing, batch: *const Batch, lost } = .nothing,

    /// `between`: memory for the rows that an attempt leaves.
    pub fn init(between: Allocator, columns: Columns, out: Out, diag: ?*Diag) Sink {
        return .{ .columns = columns, .out = out, .diag = diag, .rows = .init(.failing, columns), .between = .init(between) };
    }

    pub fn deinit(s: *Sink) void {
        s.between.deinit();
    }

    pub fn sink(s: *Sink) C.Sink {
        return .{ .ctx = s, .begin = begin, .encode = encode, .write = write, .took = took, .commit = commit, .abort = abort };
    }

    fn begin(ctx: *anyopaque, lease: C.Lease) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        s.rows = .init(lease.allocator, s.columns);
        s.enough = @min(batch_bytes, @max(C.Lease.least_bytes, lease.bytes / frames.small_part));
        switch (s.left) {
            .nothing => return,
            .lost => return error.OutOfMemory,
            .batch => |batch| try s.give(batch.*),
        }
        s.left = .nothing;
        _ = s.between.reset(.free_all);
    }

    fn write(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        s.taken = 0;
        switch (offer) {
            .tile => |tile| {
                if (tile.columns.len != s.columns.width) return error.SchemaMismatch;
                var lane: usize = 0;
                while (true) {
                    const before = s.rows.rows;
                    const filled = s.rows.fill(tile, lane, s.enough);
                    s.taken += s.rows.rows - before;
                    lane = filled.lane;
                    switch (filled.why) {
                        .end => return,
                        .enough => try s.handOn(),
                        .refused => { // and this says why
                            const some = s.rows.rows;
                            lane = try s.rows.take(tile, lane, s.enough, s.diag);
                            s.taken += s.rows.rows - some;
                        },
                    }
                }
            },
            .frame => |frame| {
                if (!std.mem.eql(u8, frame.format, Rows.name)) return error.UnexpectedFrame;
                const batch: *const Batch = @ptrCast(@alignCast(frame.metadata.?));
                const is_small = batch.rows <= batch_rows / small and batch.body.len <= s.enough / small;
                if (!is_small or s.rows.rows + batch.rows > batch_rows or s.rows.size >= s.enough) try s.handOn();
                if (is_small) return s.rows.join(batch.*);
                try s.give(batch.*);
            },
        }
    }

    fn took(ctx: *anyopaque) ?u64 {
        const s: *const Sink = @ptrCast(@alignCast(ctx));
        return if (s.broken) null else s.taken;
    }

    fn handOn(s: *Sink) !void {
        if (s.rows.rows == 0) return;
        try s.give(s.rows.lend());
        s.rows.clear();
    }

    fn give(s: *Sink, batch: ?Batch) !void {
        if (s.broken) return error.WriteFailed;
        errdefer s.broken = true;
        if (!s.begun) try s.out.schema(s.out.ctx, s.columns.fields);
        s.begun = true;
        if (batch) |some| try s.out.batch(s.out.ctx, some);
    }

    fn commit(ctx: *anyopaque) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        try s.handOn();
        try s.give(null);
        s.empty();
    }

    fn abort(ctx: *anyopaque) void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        if (s.rows.rows > 0 and !s.broken)
            s.left = if (kept(s.rows.lend(), s.between.allocator())) |batch| .{ .batch = batch } else |_| .lost;
        s.empty();
    }

    /// The attempt gets its memory back.
    fn empty(s: *Sink) void {
        s.rows.deinit();
        s.rows = .init(.failing, s.columns);
    }

    fn encode(ctx: *const anyopaque, lease: C.Lease, workers: usize) anyerror!C.RunningStep {
        const s: *const Sink = @ptrCast(@alignCast(ctx));
        return frames.start(Rows, s.columns, batch_bytes, lease, workers);
    }
};
