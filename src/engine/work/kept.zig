//! Rows that are kept, in chunks that nobody moves.
//!
//! A row's number is its chunk and its place in it. So a value is found with two loads however many rows there are, and
//! while more rows come in, those that are here can be read: values and texts stay where they are until they are given
//! back. Nothing is held twice, not even while a set grows.
//!
//! The rows lie as they came, which depends on how quick each worker was. How they stand in the input is in the `runs`.
const std = @import("std");
const C = @import("../contract.zig");
const rows = @import("rows.zig");
const Block = @import("block.zig").Block;
const shapes = @import("../shapes.zig");
const Allocator = std.mem.Allocator;

/// How many rows the first chunk has room for. Each one after it has twice as many, up to a full one. So a set of few
/// rows is small, and one of many is never more than a chunk larger than its rows. How many come at once makes no
/// difference, here and for texts: the same rows take the same memory however long the tiles are.
const first_rows = 64;
/// The same for a block of texts of which nobody knows how many come, in bytes.
const first_bytes = 1 << 10;
/// Texts are put together in blocks of about this many bytes. Such a block is a mapping of its own, so what it takes is
/// what was asked for. Many small blocks of as many sizes would leave holes between them in the heap of every worker.
const block_bytes = 64 << 10;
/// A longer text that has no room in the last block gets one for itself, and the last one stays for others. So no block
/// loses more than an eighth.
const long_text = block_bytes / 8;
/// From this size on a block is sure to be a mapping, and can become smaller where it is.
const mapped_bytes = block_bytes / 2;

/// Rows that lie next to each other in a chunk and come from one segment, in the order of the input. Of the rows that
/// were between them there, some may be missing.
pub const Run = struct {
    first: C.Position,
    chunk: u32,
    place: u32,
    len: u32,

    pub fn before(_: void, a: Run, b: Run) bool {
        return a.first.before(b.first);
    }
};

/// A set of rows. One worker adds to it at a time. Any number may read what is there, if nobody adds.
pub const Rows = struct {
    a: Allocator,
    /// A full chunk has room for two to the power of this many rows.
    shift: u5,
    columns: []Column,
    chunks: std.ArrayList(Chunk) = .empty,
    /// As the rows came, until `together` sorts them.
    runs: std.ArrayList(Run) = .empty,
    len: usize = 0,
    /// Where the row that was added last stands in the input. Null if the next one begins a run in any case.
    latest: ?C.Position = null,
    /// Where chunks get their names from, if several sets have names in common. Then a name says which row it is among
    /// the rows of all of them. Otherwise a row's name is its number.
    names: ?*std.atomic.Value(u32) = null,

    pub fn init(a: Allocator, lanes: []const C.Lane, shift: u5) !Rows {
        const columns = try a.alloc(Column, lanes.len);
        for (columns, lanes) |*column, lane| column.* = .{ .lane = lane };
        return .{ .a = a, .shift = shift, .columns = columns };
    }

    /// None yet, but with the same columns.
    pub fn like(k: *const Rows, shift: u5) !Rows {
        const columns = try k.a.alloc(Column, k.columns.len);
        for (columns, k.columns) |*column, from| column.* = .{ .lane = from.lane };
        return .{ .a = k.a, .shift = shift, .columns = columns };
    }

    pub fn deinit(k: *Rows) void {
        for (0..k.chunks.items.len) |chunk| k.giveBack(chunk);
        for (k.columns) |*column| {
            if (column.lends) for (column.texts.items) |*some| some.deinit(k.a);
            column.values.deinit(k.a);
            column.valid.deinit(k.a);
            column.texts.deinit(k.a);
        }
        k.a.free(k.columns);
        k.chunks.deinit(k.a);
        k.runs.deinit(k.a);
        k.* = undefined;
    }

    /// Add some rows of `input`, which `columns` were computed from, and say what their names are if somebody wants to
    /// know. If that fails, none of a chunk's rows are there or all of them.
    pub fn append(k: *Rows, input: C.Tile, columns: []const C.Column, lanes: rows.Lanes, names: ?[]u32) !void {
        if (names) |all| std.debug.assert(all.len == lanes.each.len);
        // A run counts its rows' places from the first one on.
        std.debug.assert(input.positions.len == 0);
        if (columns.len != k.columns.len) return error.SchemaMismatch;
        for (k.columns, columns) |column, from| if (rows.columnType(from) != column.lane) return error.SchemaMismatch;
        var left = lanes.each;
        while (left.len > 0) {
            const n = try k.open();
            const chunk = &k.chunks.items[n];
            const some: rows.Lanes = .of(left[0..@min(left.len, chunk.room - chunk.len)]);
            const count: u32 = @intCast(some.each.len);
            const first = try input.position(some.each[0]);
            const last = try input.position(some.each[count - 1]);
            // First all that can fail, so that no row is ever half there.
            try k.runs.ensureUnusedCapacity(k.a, 1);
            errdefer for (k.columns) |*column| column.unprepare(k.a, n);
            for (k.columns, columns) |*column, from| try column.prepare(k.a, n, chunk.*, k.len, from, some);
            for (k.columns, columns) |*column, from| column.write(n, chunk.len, from, some);

            const goes_on = if (k.latest) |before| before.segment == first.segment and before.before(first) and
                k.runs.items[k.runs.items.len - 1].chunk == n else false;
            if (goes_on)
                k.runs.items[k.runs.items.len - 1].len += count
            else
                k.runs.appendAssumeCapacity(.{ .first = first, .chunk = @intCast(n), .place = chunk.len, .len = count });
            if (names) |all| for (all[lanes.each.len - left.len ..][0..count], chunk.len..) |*to, place| {
                to.* = @intCast(@as(u64, chunk.name) << k.shift | place);
            };
            k.latest = last;
            chunk.len += count;
            if (chunk.len == chunk.room) for (k.columns) |*column| if (column.lane == .bytes) column.texts.items[n].trim(k.a);
            k.len += count;
            left = left[count..];
        }
    }

    /// The next row begins a run, even if it comes after the last one here: rows from between them may be in another set.
    pub fn startRun(k: *Rows) void {
        k.latest = null;
    }

    /// The chunk that the next row goes to.
    fn open(k: *Rows) !usize {
        const n = k.chunks.items.len;
        if (n > 0 and k.chunks.items[n - 1].len < k.chunks.items[n - 1].room) return n - 1;
        const name: u32 = if (k.names) |common| common.fetchAdd(1, .monotonic) else @intCast(n);
        if (name >= @as(u64, 1) << (32 - @as(u6, k.shift))) return error.TooManyRows;
        const twice = if (n > 0) 2 * @as(usize, k.chunks.items[n - 1].room) else first_rows;
        try k.addChunk(name, @intCast(@min(twice, @as(usize, 1) << k.shift)));
        return n;
    }

    /// No more rows come: what the last chunk still has room for is given back. So the set holds what its rows need, and
    /// how much that is doesn't depend on how many workers share them. The rows of that chunk may move. If it fails, they
    /// are gone, which only somebody who gives up can live with.
    pub fn close(k: *Rows) !void {
        if (k.chunks.items.len == 0) return;
        const n = k.chunks.items.len - 1;
        const chunk = &k.chunks.items[n];
        for (k.columns, 0..) |*column, done| column.fit(k.a, n, chunk.*) catch |err| {
            for (k.columns[0..done]) |*other| other.free(k.a, n, chunk.len);
            for (k.columns[done..]) |*other| other.free(k.a, n, chunk.room);
            k.len -= chunk.len;
            chunk.* = .{ .room = 0, .name = chunk.name };
            return err;
        };
        chunk.room = chunk.len;
    }

    fn addChunk(k: *Rows, name: u32, room: u32) !void {
        try k.chunks.ensureUnusedCapacity(k.a, 1);
        var made: usize = 0;
        errdefer for (k.columns[0..made]) |*column| column.pop(k.a, room);
        for (k.columns) |*column| {
            try column.push(k.a, room);
            made += 1;
        }
        k.chunks.appendAssumeCapacity(.{ .room = room, .name = name });
    }

    /// All rows of `parts` in one set, which leaves them empty. No row moves, but those of later parts get new numbers.
    /// Names that the parts have in common stay. The runs are in the order of the input. The parts have one allocator,
    /// since the chunks stay what they are.
    pub fn together(parts: []Rows) !Rows {
        const a = parts[0].a;
        const lanes = try a.alloc(C.Lane, parts[0].columns.len);
        defer a.free(lanes);
        for (lanes, parts[0].columns) |*lane, column| lane.* = column.lane;
        var all: Rows = try .init(a, lanes, parts[0].shift);
        errdefer all.deinit();
        all.names = parts[0].names;
        var chunks: usize = 0;
        var runs: usize = 0;
        for (parts) |part| {
            std.debug.assert(part.shift == all.shift and part.names == all.names);
            chunks += part.chunks.items.len;
            runs += part.runs.items.len;
        }
        if (chunks > @as(u64, 1) << (32 - @as(u6, all.shift))) return error.TooManyRows;
        try all.runs.ensureTotalCapacityPrecise(a, runs);
        try all.roomFor(chunks);
        // From here on nothing fails, so every chunk belongs to exactly one set.
        for (parts) |*part| {
            const before: u32 = @intCast(all.chunks.items.len);
            all.chunks.appendSliceAssumeCapacity(part.chunks.items);
            if (all.names == null) for (all.chunks.items[before..], before..) |*chunk, n| {
                chunk.name = @intCast(n);
            };
            for (all.columns, part.columns) |*column, *from| {
                std.debug.assert(column.lane == from.lane and !from.lends);
                column.values.appendSliceAssumeCapacity(from.values.items);
                column.valid.appendSliceAssumeCapacity(from.valid.items);
                column.texts.appendSliceAssumeCapacity(from.texts.items);
                column.nulls = column.nulls or from.nulls;
            }
            for (part.runs.items) |run| {
                all.runs.appendAssumeCapacity(run);
                all.runs.items[all.runs.items.len - 1].chunk += before;
            }
            all.len += part.len;
            part.forget();
        }
        std.mem.sort(Run, all.runs.items, {}, Run.before);
        return all;
    }

    /// The same for sets with names in common, but each chunk goes to the place that its name says, of `names` in all.
    /// So a row's number is its name. There are no runs, and nothing at places whose chunk nobody has.
    pub fn byName(a: Allocator, lanes: []const C.Lane, shift: u5, names: usize, parts: []const *Rows) !Rows {
        var all: Rows = try .init(a, lanes, shift);
        errdefer all.deinit();
        try all.roomFor(names);
        for (0..names) |name| all.chunks.appendAssumeCapacity(.{ .room = 0, .name = @intCast(name) });
        for (all.columns) |*column| {
            column.values.items.len = names;
            column.valid.appendNTimesAssumeCapacity(null, names);
            if (column.lane == .bytes) column.texts.appendNTimesAssumeCapacity(.{}, names);
        }
        for (parts) |part| {
            std.debug.assert(part.shift == shift);
            for (part.chunks.items, 0..) |chunk, n| {
                std.debug.assert(all.chunks.items[chunk.name].room == 0);
                all.chunks.items[chunk.name] = chunk;
                for (all.columns, part.columns) |*column, *from| {
                    column.values.items[chunk.name] = from.values.items[n];
                    column.valid.items[chunk.name] = from.valid.items[n];
                    if (column.lane == .bytes) column.texts.items[chunk.name] = from.texts.items[n];
                }
            }
            for (all.columns, part.columns) |*column, *from| {
                std.debug.assert(column.lane == from.lane);
                column.nulls = column.nulls or from.nulls;
            }
            all.len += part.len;
            part.forget();
        }
        return all;
    }

    fn roomFor(k: *Rows, chunks: usize) !void {
        try k.chunks.ensureTotalCapacityPrecise(k.a, chunks);
        for (k.columns) |*column| {
            try column.values.ensureTotalCapacityPrecise(k.a, chunks);
            try column.valid.ensureTotalCapacityPrecise(k.a, chunks);
            if (column.lane == .bytes) try column.texts.ensureTotalCapacityPrecise(k.a, chunks);
        }
    }

    /// The chunks belong to another set now.
    fn forget(k: *Rows) void {
        for (k.columns) |*column| {
            column.values.clearAndFree(k.a);
            column.valid.clearAndFree(k.a);
            column.texts.clearAndFree(k.a);
            column.nulls = false;
            column.bytes = 0;
        }
        k.chunks.clearAndFree(k.a);
        k.runs.clearAndFree(k.a);
        k.len = 0;
        k.latest = null;
    }

    /// More columns for the same rows, in a set of their own: a row has the same number there, and a chunk the same
    /// name. Every row's values are still to be written, with `cells`.
    pub fn beside(k: *const Rows, schema: C.Schema) !Rows {
        const lanes = try k.a.alloc(C.Lane, schema.len);
        defer k.a.free(lanes);
        for (lanes, schema) |*lane, field| lane.* = field.lane();
        var new: Rows = try .init(k.a, lanes, k.shift);
        errdefer new.deinit();
        new.names = k.names;
        for (k.chunks.items, 0..) |chunk, n| {
            try new.addChunk(chunk.name, chunk.len);
            for (new.columns, schema) |*column, field| if (field.nullable) try column.addBits(k.a, n, chunk.len);
            new.chunks.items[n].len = chunk.len;
            new.len += chunk.len;
        }
        return new;
    }

    /// A column's values by row, for loops over many.
    pub fn cells(k: *const Rows, comptime lane: C.Lane, column: usize) Cells(lane) {
        const from = &k.columns[column];
        std.debug.assert(from.lane == lane);
        return .{ .values = from.values.items, .valid = from.valid.items, .nulls = from.nulls, .shift = k.shift, .mask = k.mask() };
    }

    pub fn Cells(comptime lane: C.Lane) type {
        return struct {
            const Own = @This();
            values: []const *anyopaque,
            valid: []const ?[*]u64,
            /// Whether any row may have none.
            nulls: bool,
            shift: u5,
            mask: u32,

            inline fn cell(own: Own, row: u32) *rows.Of(lane) {
                const chunk: [*]rows.Of(lane) = @ptrCast(@alignCast(own.values[row >> own.shift]));
                return &chunk[row & own.mask];
            }
            pub inline fn at(own: Own, row: u32) rows.Of(lane) {
                return own.cell(row).*;
            }
            pub inline fn has(own: Own, row: u32) bool {
                const bits = own.valid[row >> own.shift] orelse return true;
                const place = row & own.mask;
                return bits[place >> 6] >> @truncate(place) & 1 != 0;
            }
            pub inline fn put(own: Own, row: u32, x: rows.Of(lane)) void {
                own.cell(row).* = x;
            }
            /// Only where the field said that there can be a NULL.
            pub inline fn putNull(own: Own, row: u32) void {
                own.cell(row).* = if (lane == .bytes) "" else std.mem.zeroes(rows.Of(lane));
                const place = row & own.mask;
                own.valid[row >> own.shift].?[place >> 6] &= ~(@as(u64, 1) << @truncate(place));
            }
        };
    }

    pub fn number(k: *const Rows, chunk: usize, place: usize) u32 {
        return @intCast(chunk << k.shift | place);
    }

    pub fn value(k: *const Rows, column: usize, row: u32) ?rows.Value {
        const from = &k.columns[column];
        const chunk = row >> k.shift;
        const place = row & k.mask();
        std.debug.assert(place < k.chunks.items[chunk].len);
        if (from.valid.items[chunk]) |bits| if (!C.isSet(bits[0..words(place + 1)], place)) return null;
        switch (from.lane) {
            inline else => |lane| return @unionInit(rows.Value, @tagName(lane), from.of(lane, chunk)[place]),
        }
    }

    /// The rows with these numbers, in this order. One may be asked for more than once. The texts are lent.
    pub fn gather(k: *const Rows, a: Allocator, numbers: []const u32) !C.Tile {
        // A chunk that was given back has no rows, but where its values were may be something else by now.
        if (std.debug.runtime_safety) for (numbers) |row| std.debug.assert(row & k.mask() < k.chunks.items[row >> k.shift].len);
        const columns = try a.alloc(C.Column, k.columns.len);
        for (columns, k.columns) |*to, *from| to.* = try from.gather(a, numbers, k.shift);
        return .{ .columns = columns, .len = numbers.len };
    }

    /// All rows of a chunk, as they lie. Good until it is given back.
    pub fn lend(k: *const Rows, a: Allocator, chunk: usize) !C.Tile {
        const len = k.chunks.items[chunk].len;
        const columns = try a.alloc(C.Column, k.columns.len);
        for (columns, k.columns) |*to, *from| to.* = .{
            .valid = if (from.valid.items[chunk]) |bits| bits[0..words(len)] else &.{},
            .data = switch (from.lane) {
                inline else => |lane| @unionInit(@FieldType(C.Column, "data"), @tagName(lane), from.of(lane, chunk)[0..len]),
            },
        };
        return .{ .columns = columns, .len = len };
    }

    /// Nobody reads the rows of this chunk any more. The others keep their numbers. Several workers may give back
    /// different chunks at once.
    pub fn giveBack(k: *Rows, chunk: usize) void {
        const gone = &k.chunks.items[chunk];
        if (gone.room == 0) return;
        for (k.columns) |*column| column.free(k.a, chunk, gone.room);
        _ = @atomicRmw(usize, &k.len, .Sub, gone.len, .monotonic);
        gone.* = .{ .room = 0, .name = gone.name };
    }

    /// From now on others may hold texts of these columns, so they stay until the whole set goes.
    pub fn lendTexts(k: *Rows, columns: []const usize) void {
        for (columns) |column| k.columns[column].lends = true;
    }

    fn mask(k: *const Rows) u32 {
        return (@as(u32, 1) << k.shift) - 1;
    }
};

/// Finds rows by where they stand in the input, once a set is `together`.
pub const Places = struct {
    /// By run: how many rows come before it.
    before: []const usize,

    pub fn init(a: Allocator, of: *const Rows) !Places {
        const before = try a.alloc(usize, of.runs.items.len);
        var n: usize = 0;
        for (before, of.runs.items) |*to, run| {
            to.* = n;
            n += run.len;
        }
        return .{ .before = before };
    }

    pub fn deinit(places: Places, a: Allocator) void {
        a.free(places.before);
    }

    /// The numbers of the rows that so many others come before in the input.
    pub fn find(places: Places, of: *const Rows, indices: []const usize, numbers: []u32) void {
        const runs = of.runs.items;
        var run: usize = 0;
        for (indices, numbers) |index, *number| {
            // Mostly they are asked for one after another.
            if (index < places.before[run] or index - places.before[run] >= runs[run].len) {
                run = std.sort.partitionPoint(usize, places.before, index, notAfter) - 1;
            }
            number.* = of.number(runs[run].chunk, runs[run].place + index - places.before[run]);
        }
    }

    fn notAfter(index: usize, before: usize) bool {
        return before <= index;
    }
};

const Chunk = struct { len: u32 = 0, room: u32, name: u32 };

const Column = struct {
    lane: C.Lane,
    /// By chunk: where its values are.
    values: std.ArrayList(*anyopaque) = .empty,
    /// By chunk: a bit for each row that has a value, once there is one that has none.
    valid: std.ArrayList(?[*]u64) = .empty,
    /// By chunk: what the texts are made of. Empty for all other lanes.
    texts: std.ArrayList(Texts) = .empty,
    /// Whether any chunk has bits.
    nulls: bool = false,
    /// Whether texts outlive their chunk.
    lends: bool = false,
    /// How long all texts are together that came here, and those for which there is room now. Without the long ones.
    bytes: usize = 0,
    coming: usize = 0,

    fn of(column: *const Column, comptime lane: C.Lane, chunk: usize) [*]rows.Of(lane) {
        return @ptrCast(@alignCast(column.values.items[chunk]));
    }

    fn push(column: *Column, a: Allocator, room: u32) !void {
        try column.values.ensureUnusedCapacity(a, 1);
        try column.valid.ensureUnusedCapacity(a, 1);
        if (column.lane == .bytes) try column.texts.ensureUnusedCapacity(a, 1);
        switch (column.lane) {
            inline else => |lane| column.values.appendAssumeCapacity(@ptrCast((try a.alloc(rows.Of(lane), room)).ptr)),
        }
        column.valid.appendAssumeCapacity(null);
        if (column.lane == .bytes) column.texts.appendAssumeCapacity(.{});
    }

    fn pop(column: *Column, a: Allocator, room: u32) void {
        column.free(a, column.values.items.len - 1, room);
        _ = column.values.pop();
        _ = column.valid.pop();
        _ = column.texts.pop();
    }

    fn free(column: *Column, a: Allocator, chunk: usize, room: u32) void {
        switch (column.lane) {
            inline else => |lane| a.free(column.of(lane, chunk)[0..room]),
        }
        if (column.valid.items[chunk]) |bits| a.free(bits[0..words(room)]);
        column.valid.items[chunk] = null;
        if (column.lane == .bytes and !column.lends) column.texts.items[chunk].deinit(a);
    }

    /// Make room for these rows. The chunk already has it for values, but not for bits and what texts are made of.
    /// `before`: how many rows the set has.
    fn prepare(
        column: *Column,
        a: Allocator,
        n: usize,
        chunk: Chunk,
        before: usize,
        from: C.Column,
        some: rows.Lanes,
    ) !void {
        if (from.valid.len > 0 and column.valid.items[n] == null) {
            const none = for (some.each) |lane| {
                if (!C.isSet(from.valid, lane)) break true;
            } else false;
            if (none) try column.addBits(a, n, chunk.room);
        }
        if (column.lane != .bytes) return;
        const texts = &column.texts.items[n];
        switch (Block(C.Text).of(from, some)) {
            inline else => |given| {
                var bytes: usize = 0;
                // Many rows can have one and the same text, so together they may be longer than there are addresses.
                var long: usize = 0;
                for (0..some.each.len) |i| {
                    const len = if (given.at(i)) |text| text.len else 0;
                    if (len > long_text) long +|= len else bytes += len;
                }
                if (bytes +| long > texts.left.len) {
                    var left = texts.left.len;
                    var sum = column.bytes;
                    for (0..some.each.len) |i| {
                        const len = if (given.at(i)) |text| text.len else 0;
                        if (len > left) {
                            if (len > long_text) {
                                _ = try texts.addBlock(a, len);
                                continue;
                            }
                            // As much as the rest of the chunk will need, if its texts are as long as those before.
                            const each = @as(f64, @floatFromInt(sum + len)) / @as(f64, @floatFromInt(before + i + 1));
                            const rest: usize = @intFromFloat(@ceil(each * @as(f64, @floatFromInt(chunk.room - chunk.len - i))));
                            left = try texts.addBlock(a, @max(len, if (rest < block_bytes * 3 / 2) rest else block_bytes));
                        }
                        left -= len;
                        if (len <= long_text) sum += len;
                    }
                }
                column.coming = bytes;
            },
        }
    }

    /// Give back what was made room for, unless rows were written there.
    fn unprepare(column: *Column, a: Allocator, chunk: usize) void {
        if (column.lane == .bytes) column.texts.items[chunk].dropUnused(a);
    }

    /// Give back what a chunk has more than its rows need. If that fails, it has as much as before.
    fn fit(column: *Column, a: Allocator, n: usize, chunk: Chunk) !void {
        if (column.lane == .bytes) try column.texts.items[n].fit(a, column.of(.bytes, n)[0..chunk.len]);
        const old = column.valid.items[n];
        const bits: ?[]u64 = if (old != null) try a.alloc(u64, words(chunk.len)) else null;
        errdefer if (bits) |some| a.free(some);
        switch (column.lane) {
            inline else => |lane| {
                const all = column.of(lane, n)[0..chunk.room];
                column.values.items[n] = @ptrCast((try a.realloc(all, chunk.len)).ptr);
            },
        }
        if (bits) |some| {
            @memcpy(some, old.?[0..some.len]);
            a.free(old.?[0..words(chunk.room)]);
            column.valid.items[n] = some.ptr;
        }
    }

    /// Say of every row that it has a value.
    fn addBits(column: *Column, a: Allocator, chunk: usize, room: u32) !void {
        const bits = try a.alloc(u64, words(room));
        @memset(bits, std.math.maxInt(u64));
        column.valid.items[chunk] = bits.ptr;
        column.nulls = true;
    }

    fn write(column: *Column, chunk: usize, place: usize, from: C.Column, some: rows.Lanes) void {
        if (column.valid.items[chunk]) |bits| for (some.each, place..) |lane, to| {
            if (!C.isSet(from.valid, lane)) bits[to >> 6] &= ~(@as(u64, 1) << @truncate(to));
        };
        switch (column.lane) {
            inline else => |own| {
                const T = rows.Of(own);
                const out = column.of(own, chunk)[place..][0..some.each.len];
                const values: Block(T) = .of(from, some);
                if (T == C.Text) {
                    const texts = &column.texts.items[chunk];
                    switch (values) {
                        inline else => |given| for (out, 0..) |*to, i| {
                            to.* = if (given.at(i)) |text| texts.put(text) else "";
                        },
                    }
                    column.bytes += column.coming;
                } else switch (values) {
                    .plain => |all| copy(T, out, all.each),
                    // With each NULL comes the value that stands there. Its bit says that nobody should look.
                    .some_plain => |given| if (given.loaded()) |all| copy(T, out, all) else {
                        shapes.mark(.kept_picked, out.len);
                        for (out, given.lanes) |*to, lane| to.* = given.of_lanes[lane];
                    },
                    .coded => |all| {
                        shapes.mark(.kept_picked, out.len);
                        for (out, all.codes.each) |*to, code| to.* = all.values[code];
                    },
                    .some_coded => |given| {
                        shapes.mark(.kept_checked, out.len);
                        for (out, 0..) |*to, i| to.* = given.at(i) orelse std.mem.zeroes(T);
                    },
                }
            },
        }
    }

    fn copy(comptime T: type, out: []T, from: []const T) void {
        shapes.mark(.kept_copied, out.len);
        @memcpy(out, from);
    }

    fn gather(column: *const Column, a: Allocator, numbers: []const u32, shift: u5) !C.Column {
        const mask = (@as(u32, 1) << shift) - 1;
        const valid: []u64 = if (column.nulls) try a.alloc(u64, words(numbers.len)) else &.{};
        if (column.nulls) {
            @memset(valid, 0);
            for (numbers, 0..) |row, to| {
                const bits = column.valid.items[row >> shift];
                const place = row & mask;
                const there = if (bits) |of_chunk| of_chunk[place >> 6] >> @truncate(place) & 1 else 1;
                valid[to >> 6] |= there << @truncate(to);
            }
        }
        switch (column.lane) {
            inline else => |lane| {
                const out = try a.alloc(rows.Of(lane), numbers.len);
                for (out, numbers) |*to, row| to.* = column.of(lane, row >> shift)[row & mask];
                return .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), out) };
            },
        }
    }
};

/// What a chunk's texts are made of, in blocks that don't move either. No text goes across two of them.
pub const Texts = struct {
    blocks: std.ArrayList([]u8) = .empty,
    /// So many of them have texts. What is left of `open`, one of those, is for the next ones.
    used: usize = 0,
    open: usize = 0,
    left: []u8 = &.{},
    /// How long all blocks are together.
    bytes: usize = 0,

    pub fn deinit(own: *Texts, a: Allocator) void {
        for (own.blocks.items) |some| a.free(some);
        own.blocks.deinit(a);
        own.* = .{};
    }

    /// Room for this many bytes in one piece, for who doesn't know how many come after them. A block is no larger than
    /// an eighth of what is there already, or a 64th if `least` (see `Lease`), so little is lost if nothing comes.
    pub fn makeRoom(own: *Texts, a: Allocator, bytes: usize, least: bool) !void {
        if (bytes <= own.left.len) return;
        std.debug.assert(own.used == own.blocks.items.len);
        _ = try own.addBlock(a, @max(bytes, first_bytes, own.bytes / @as(usize, if (least) 64 else 8)));
        own.open = own.used;
        own.left = own.blocks.items[own.used];
        own.used += 1;
    }

    fn addBlock(own: *Texts, a: Allocator, bytes: usize) !usize {
        try own.blocks.ensureUnusedCapacity(a, 1);
        own.blocks.appendAssumeCapacity(try a.alloc(u8, bytes));
        own.bytes += bytes;
        return bytes;
    }

    fn dropUnused(own: *Texts, a: Allocator) void {
        while (own.blocks.items.len > own.used) {
            const last = own.blocks.pop().?;
            own.bytes -= last.len;
            a.free(last);
        }
    }

    /// Goes through the blocks as `prepare` and `makeRoom` made them.
    pub fn put(own: *Texts, text: C.Text) C.Text {
        if (text.len == 0) return "";
        if (text.len > own.left.len) {
            const block = own.blocks.items[own.used];
            own.used += 1;
            if (text.len > long_text) {
                @memcpy(block, text);
                return block;
            }
            own.open = own.used - 1;
            own.left = block;
        }
        const to = own.take(text.len);
        @memcpy(to, text);
        return to;
    }

    /// So many bytes of what `makeRoom` has made room for.
    pub fn take(own: *Texts, len: usize) []u8 {
        defer own.left = own.left[len..];
        return own.left[0..len];
    }

    /// The chunk is full. What the open block has left goes back if no text has to move for that.
    fn trim(own: *Texts, a: Allocator) void {
        if (own.left.len == 0) return;
        const block = &own.blocks.items[own.open];
        const len = @max(mapped_bytes, block.len - own.left.len);
        if (len >= block.len or !a.resize(block.*, len)) return;
        own.bytes -= block.len - len;
        block.len = len;
        own.left = &.{};
    }

    /// The open block has only what these texts of the chunk need of it.
    fn fit(own: *Texts, a: Allocator, texts: []C.Text) !void {
        if (own.left.len == 0) return;
        const block = &own.blocks.items[own.open];
        const len = block.len - own.left.len;
        const old = @intFromPtr(block.ptr);
        const room = block.len;
        block.* = try a.realloc(block.*, len);
        own.bytes -= room - len;
        own.left = &.{};
        // Those in it are the last ones, but for long ones and some without a byte.
        var more = len;
        var i = texts.len;
        while (more > 0) {
            i -= 1;
            const at = @intFromPtr(texts[i].ptr) -% old;
            if (texts[i].len == 0 or at >= room) continue;
            texts[i] = block.*[at..][0..texts[i].len];
            more -= texts[i].len;
        }
    }
};

fn words(bits: usize) usize {
    return (bits + 63) / 64;
}

const t = std.testing;

/// Rows of all lanes: every value there, some NULL, all NULL, or no rows.
const Example = enum { all_there, some_null, all_null, empty };

fn example(a: Allocator, which: Example) !C.Tile {
    const len: usize = if (which == .empty) 0 else 1300;
    const flags = try a.alloc(bool, len);
    const ints = try a.alloc(i64, len);
    const wides = try a.alloc(i128, len);
    const doubles = try a.alloc(f64, len);
    const texts = try a.alloc(C.Text, len);
    const bits = try a.alloc([words(1300)]u64, 5);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const special = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };
    var random: std.Random.DefaultPrng = .init(7);
    const r = random.random();
    for (0..len) |i| {
        flags[i] = r.boolean();
        ints[i] = r.int(i64);
        wides[i] = r.int(i128);
        doubles[i] = special[r.uintLessThan(usize, special.len)];
        texts[i] = switch (i % 4) {
            0 => "",
            1 => try std.fmt.allocPrint(a, "{d}", .{i % 90}),
            2 => "the same for many",
            else => if (i % 400 == 3) try a.dupe(u8, &@as([long_text + 1]u8, @splat('y'))) else try std.fmt.allocPrint(a, "{d} and a good deal longer than most of the others{d}", .{ i, i }),
        };
        for (bits) |*word| if (which == .some_null and r.uintLessThan(u8, 9) > 0) {
            word[i / 64] |= @as(u64, 1) << @truncate(i);
        };
    }
    var valid: [5][]const u64 = undefined;
    for (&valid, bits) |*some, *all| some.* = if (which == .all_there or which == .empty) &.{} else all;
    return .{ .len = len, .columns = try a.dupe(C.Column, &.{
        .{ .valid = valid[0], .data = .{ .boolean = flags } },
        .{ .valid = valid[1], .data = .{ .int = ints } },
        .{ .valid = valid[2], .data = .{ .wide = wides } },
        .{ .valid = valid[3], .data = .{ .double = doubles } },
        .{ .valid = valid[4], .data = .{ .bytes = texts } },
    }) };
}

const example_lanes = [_]C.Lane{ .boolean, .int, .wide, .double, .bytes };

/// Bit for bit: what is kept is what came, also where two values count as equal.
fn expectSame(want: ?rows.Value, got: ?rows.Value) !void {
    const same = if (want) |x| if (got) |y| switch (x) {
        .double => |d| @as(u64, @bitCast(d)) == @as(u64, @bitCast(y.double)),
        .bytes => |text| std.mem.eql(u8, text, y.bytes),
        else => std.meta.eql(x, y),
    } else false else got == null;
    if (same) return;
    // This says what they are, but takes some for equal that differ in their bits.
    try t.expectEqual(want, got);
    return error.TestExpectedEqual;
}

fn appendAll(k: *Rows, tile: C.Tile) !void {
    var from: usize = 0;
    var buffer: [rows.block]u32 = undefined;
    while (rows.nextBlock(tile, &from, &buffer)) |lanes| try k.append(tile, tile.columns, lanes, null);
}

/// The numbers of all rows in the order of the input.
fn inOrder(a: Allocator, k: *const Rows) ![]u32 {
    var out: std.ArrayList(u32) = .empty;
    for (k.runs.items) |run| for (0..run.len) |i| try out.append(a, k.number(run.chunk, run.place + i));
    return out.items;
}

test "engine kept: rows are kept as they are, in whatever way tiles say them, for any size of the chunks" {
    var seen: Seen = .initFill(@splat(@splat(false)));
    for (std.enums.values(Example)) |which| for ([_]u5{ 5, 12 }) |shift| {
        errdefer std.debug.print("rows: {t}, chunks of 2^{d}\n", .{ which, shift });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var scratch: std.heap.ArenaAllocator = .init(t.allocator);
            defer scratch.deinit();
            const a = scratch.allocator();
            var k: Rows = try .init(t.allocator, &example_lanes, shift);
            defer k.deinit();
            // The second column by itself, to see which loop took it.
            var ints: Rows = try .init(t.allocator, &.{.int}, shift);
            defer ints.deinit();
            var tile_no: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) {
                try appendAll(&k, tile);
                shapes.forget();
                var narrow = tile;
                narrow.columns = tile.columns[1..2];
                try appendAll(&ints, narrow);
                const said = way.said(tile_no, 1);
                const form = for (shapes.Said.all, 0..) |form, i| {
                    if (std.meta.eql(form, said)) break i;
                } else unreachable;
                for (std.enums.values(shapes.Path)) |path| if (shapes.rowsBy(path) > 0) {
                    seen.getPtr(path)[form][@backingInt(way.keep(tile_no))] = true;
                };
            }

            try t.expectEqual(plain.len, k.len);
            const numbers = try inOrder(a, &k);
            try t.expectEqual(plain.len, numbers.len);
            const again = try a.dupe(u32, numbers);
            std.mem.reverse(u32, again);
            const forth = try k.gather(a, numbers);
            const back = try k.gather(a, again);
            for (plain.columns, forth.columns, back.columns, 0..) |want, one, two, column| for (numbers, 0..) |row, i| {
                try expectSame(rows.value(want, i), k.value(column, row));
                try expectSame(rows.value(want, i), rows.value(one, i));
                try expectSame(rows.value(want, i), rows.value(two, plain.len - 1 - i));
            };
            var lent_rows: usize = 0;
            for (k.chunks.items, 0..) |chunk, n| {
                const lent = try k.lend(a, n);
                try t.expectEqual(chunk.len, lent.len);
                for (lent.columns, 0..) |got, column| for (0..lent.len) |place|
                    try expectSame(k.value(column, k.number(n, place)), rows.value(got, place));
                lent_rows += lent.len;
            }
            try t.expectEqual(plain.len, lent_rows);
        }
    };
    for (shapes.Said.all, 0..) |said, form| for (std.enums.values(shapes.Keep)) |keep| {
        errdefer std.debug.print("{any} with keep {t}\n", .{ said, keep });
        const all_kept = keep == .absent or keep == .all;
        const codes = said.data == .codes;
        // Lanes that are dropped because they are NULL need bits, also in a column that has none otherwise.
        const bits = said.bits or keep == .drops_nulls;
        if (!codes and all_kept) try t.expect(seen.get(.kept_copied)[form][@backingInt(keep)]);
        if (if (codes) all_kept and !bits else !all_kept) try t.expect(seen.get(.kept_picked)[form][@backingInt(keep)]);
        if (codes and (bits or !all_kept)) try t.expect(seen.get(.kept_checked)[form][@backingInt(keep)]);
    };
}

/// For which forms of a column a loop has run with which `keep`.
const Seen = std.EnumArray(shapes.Path, [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool);

fn intTile(segment: u64, first: u64, values: []const i64, column: *[1]C.Column) C.Tile {
    column.* = .{.{ .data = .{ .int = values } }};
    return .{ .segment = segment, .first = first, .len = values.len, .columns = column };
}

/// Two workers, of whom the one with the later rows was quicker.
fn reversed(a: Allocator) !Rows {
    var parts: [2]Rows = .{ try .init(a, &.{.int}, 4), try .init(a, &.{.int}, 4) };
    defer for (&parts) |*part| part.deinit();
    var column: [1]C.Column = undefined;
    try appendAll(&parts[0], intTile(1, 0, &.{ 1, 2 }, &column));
    try appendAll(&parts[1], intTile(0, 0, &.{ 3, 4 }, &column));
    return .together(&parts);
}

test "engine kept: the input's order doesn't depend on who was quicker, and several may gather any rows at once" {
    var k = try reversed(t.allocator);
    defer k.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const numbers = try inOrder(arena.allocator(), &k);
    const all = try k.gather(arena.allocator(), numbers);
    try t.expectEqualSlices(i64, &.{ 3, 4, 1, 2 }, all.columns[0].data.int);

    const Reader = struct {
        fn run(from: *const Rows, wanted: []const u32, failed: *std.atomic.Value(bool)) void {
            var own: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer own.deinit();
            for (0..200) |_| {
                const got = from.gather(own.allocator(), wanted) catch return failed.store(true, .monotonic);
                if (!std.mem.eql(i64, &.{ 2, 3, 2 }, got.columns[0].data.int)) failed.store(true, .monotonic);
            }
        }
    };
    const wanted = [_]u32{ numbers[3], numbers[0], numbers[3] };
    var failed: std.atomic.Value(bool) = .init(false);
    var threads: [2]std.Thread = undefined;
    for (&threads) |*thread| thread.* = try .spawn(.{}, Reader.run, .{ &k, &wanted, &failed });
    for (threads) |thread| thread.join();
    try t.expect(!failed.load(.monotonic));
}

test "engine kept: a run ends where the segment, the chunk or the order does" {
    var k: Rows = try .init(t.allocator, &.{.int}, 2);
    defer k.deinit();
    var column: [1]C.Column = undefined;
    var some = intTile(3, 10, &.{ 0, 1, 2, 3 }, &column);
    some.keep = &.{0b1011};
    try appendAll(&k, some); // rows 10, 11 and 13
    try appendAll(&k, intTile(3, 14, &.{ 4, 5 }, &column)); // the first still fits in the chunk
    try appendAll(&k, intTile(3, 2, &.{6}, &column)); // back again
    try appendAll(&k, intTile(4, 20, &.{7}, &column));
    const want = [_]Run{
        .{ .first = .{ .segment = 3, .row = 10 }, .chunk = 0, .place = 0, .len = 4 },
        .{ .first = .{ .segment = 3, .row = 15 }, .chunk = 1, .place = 0, .len = 1 },
        .{ .first = .{ .segment = 3, .row = 2 }, .chunk = 1, .place = 1, .len = 1 },
        .{ .first = .{ .segment = 4, .row = 20 }, .chunk = 1, .place = 2, .len = 1 },
    };
    try t.expectEqualSlices(Run, &want, k.runs.items);
}

test "engine kept: nothing moves while more comes in, nothing is held twice, and a chunk can be given back" {
    var counted: std.testing.FailingAllocator = .init(t.allocator, .{});
    const a = counted.allocator();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var k: Rows = try .init(a, &.{ .int, .bytes }, 12);
    defer k.deinit();
    const n = 1024;
    var ints: [n]i64 = undefined;
    var texts: [n]C.Text = undefined;
    for (&ints, &texts, 0..) |*x, *text, i| {
        x.* = @intCast(i);
        text.* = "twenty bytes of text";
    }
    const columns = [_]C.Column{ .{ .data = .{ .int = &ints } }, .{ .data = .{ .bytes = &texts } } };
    var early: C.Text = undefined;
    var most: usize = 0;
    for (0..60) |i| {
        try appendAll(&k, .{ .first = i * n, .len = n, .columns = &columns });
        if (i == 0) early = k.value(1, 5).?.bytes;
        most = @max(most, counted.allocated_bytes - counted.freed_bytes);
    }
    try t.expectEqual(early.ptr, k.value(1, 5).?.bytes.ptr);
    // Nowhere more than its rows, one open chunk, and an eighth for what texts leave empty.
    const row = 8 + 16 + 20;
    try t.expect(most <= (60 * n + 4096) * row * 9 / 8);

    const before = counted.allocated_bytes - counted.freed_bytes;
    const gone = k.chunks.items[3].len;
    k.giveBack(3);
    k.giveBack(3);
    try t.expect(before - (counted.allocated_bytes - counted.freed_bytes) >= gone * row);
    try t.expectEqual(60 * n - gone, k.len);
    const next = k.number(4, 0);
    try t.expectEqual(k.value(0, next).?.int + 1, k.value(0, next + 1).?.int);
    try appendAll(&k, .{ .first = 60 * n, .len = n, .columns = &columns });
    try t.expectEqual(61 * n - gone, k.len);
}

test "engine kept: the same rows take the same memory however long the tiles are, and not less if several share them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const n = 9001;
    const ints = try arena.allocator().alloc(i64, n);
    const texts = try arena.allocator().alloc(C.Text, n);
    const bits = try arena.allocator().alloc(u64, words(n));
    @memset(bits, std.math.maxInt(u64));
    bits[70] = 5;
    var random: std.Random.DefaultPrng = .init(3);
    const long: [20_000]u8 = @splat('x');
    var exact: usize = 0;
    for (ints, texts, 0..) |*x, *text, i| {
        x.* = @intCast(i);
        text.* = long[0..switch (i) {
            2500 => 3000,
            2510, 4000, 9000 => long_text + 1,
            2511, 7000 => long.len,
            else => random.random().uintLessThan(usize, 40),
        }];
        exact += text.len;
    }
    const columns = [_]C.Column{ .{ .valid = bits, .data = .{ .int = ints } }, .{ .data = .{ .bytes = texts } } };
    exact += n * (8 + 16) + 8 * words(n);

    var open: ?usize = null;
    var alone: ?usize = null;
    for ([_]usize{ 1, 1, 1, 1, 3, 8 }, [_]usize{ 1, 7, 1024, n, 512, 512 }) |workers, each| {
        errdefer std.debug.print("{d} workers, tiles of {d} rows\n", .{ workers, each });
        var counted: std.testing.FailingAllocator = .init(t.allocator, .{});
        var parts: [8]Rows = undefined;
        for (parts[0..workers]) |*part| part.* = try .init(counted.allocator(), &.{ .int, .bytes }, 12);
        defer for (parts[0..workers]) |*part| part.deinit();
        var from: usize = 0;
        var lanes: [n]u32 = undefined;
        while (from < n) : (from += each) {
            const some = lanes[0..@min(each, n - from)];
            for (some, from..) |*lane, i| lane.* = @intCast(i);
            // A segment has the rows of one worker.
            const segment = if (workers == 1) 0 else from / each;
            try parts[from / each % workers].append(.{ .segment = segment, .len = n, .columns = &columns }, &columns, .of(some), null);
        }
        const before = counted.allocated_bytes - counted.freed_bytes;
        if (workers == 1) try t.expectEqual(open orelse before, before);
        open = open orelse before;

        for (parts[0..workers]) |*part| try part.close();
        var k = try Rows.together(parts[0..workers]);
        defer k.deinit();
        const held = counted.allocated_bytes - counted.freed_bytes;
        if (workers == 1) try t.expectEqual(alone orelse held, held) else try t.expect(held >= alone.?);
        alone = alone orelse held;
        // For the lists of chunks and runs, and what texts leave empty.
        try t.expect(held > exact and held < exact + exact / 50 + workers * 4096);
        const numbers = try inOrder(arena.allocator(), &k);
        try t.expectEqual(n, numbers.len);
        for (columns, 0..) |want, column| for (numbers, 0..) |row, i| try expectSame(rows.value(want, i), k.value(column, row));
    }
}

test "engine kept: a set has as many rows as numbers, and says so when they run out" {
    var k: Rows = try .init(t.allocator, &.{.boolean}, 31);
    defer k.deinit();
    const flags: [first_rows]bool = @splat(true);
    const tile: C.Tile = .{ .len = flags.len, .columns = &.{.{ .data = .{ .boolean = &flags } }} };
    // Two chunks are all there can be of this size, and the first two aren't full ones yet.
    for (0..3) |_| try appendAll(&k, tile);
    try t.expectError(error.TooManyRows, appendAll(&k, tile));
    try t.expectEqual(3 * first_rows, k.len);
    try t.expectError(error.SchemaMismatch, k.append(tile, &.{}, .of(&.{0}), null));
    try t.expectError(error.SchemaMismatch, k.append(tile, &.{.{ .data = .{ .int = &.{1} } }}, .of(&.{0}), null));
}

test "engine kept: a row's name finds it among all sets that have names in common, also after they are put together" {
    var names: std.atomic.Value(u32) = .init(0);
    var parts: [2]Rows = .{ try .init(t.allocator, &.{.int}, 3), try .init(t.allocator, &.{.int}, 3) };
    defer for (&parts) |*part| part.deinit();
    for (&parts) |*part| part.names = &names;
    var said: [2][30]u32 = undefined;
    var column: [1]C.Column = undefined;
    // In turn, and now and then across the end of a chunk.
    for (0..10) |i| for (&parts, &said, 0..) |*part, *of_part, n| {
        const first: i64 = @intCast(100 * n + 3 * i);
        const tile = intTile(n, 3 * i, &.{ first, first + 1, first + 2 }, &column);
        try part.append(tile, tile.columns, .of(&.{ 0, 1, 2 }), of_part[3 * i ..][0..3]);
    };
    var k = try Rows.together(&parts);
    defer k.deinit();
    var by_name: [8]usize = undefined;
    try t.expectEqual(8, k.chunks.items.len);
    for (k.chunks.items, 0..) |chunk, n| by_name[chunk.name] = n;
    for (said, 0..) |of_part, n| for (of_part, 0..) |name, i| {
        const row = k.number(by_name[name >> 3], name & 7);
        try t.expectEqual(@as(i64, @intCast(100 * n + i)), k.value(0, row).?.int);
    };

    // Without common names a row's name is its number, wherever it ends up.
    var alone: [1]Rows = .{try .init(t.allocator, &.{.int}, 3)};
    defer alone[0].deinit();
    const tile = intTile(0, 0, &.{ 5, 6, 7, 8, 9, 10, 11, 12, 13, 14 }, &column);
    var numbers: [10]u32 = undefined;
    try alone[0].append(tile, tile.columns, .of(&.{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 }), &numbers);
    for (numbers, 5..) |row, x| try t.expectEqual(@as(i64, @intCast(x)), alone[0].value(0, row).?.int);
}

test "engine kept: rows without columns count, and so do parts without rows" {
    var parts: [3]Rows = .{ try .init(t.allocator, &.{}, 5), try .init(t.allocator, &.{}, 5), try .init(t.allocator, &.{}, 5) };
    defer for (&parts) |*part| part.deinit();
    try appendAll(&parts[1], .{ .len = 70, .columns = &.{} });
    var k = try Rows.together(&parts);
    defer k.deinit();
    try t.expectEqual(70, k.len);
    try t.expectEqual(0, parts[1].len);
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try t.expectEqual(2, (try k.gather(arena.allocator(), &.{ 69, 0 })).len);
}

/// Two sets with names in common, and beside each other what somebody writes for their rows.
fn writeBeside(a: Allocator) !void {
    var names: std.atomic.Value(u32) = .init(0);
    var parts: [2]Rows = undefined;
    parts[0] = try .init(a, &.{.int}, 3);
    defer parts[0].deinit();
    parts[1] = try .init(a, &.{.int}, 3);
    defer parts[1].deinit();
    var said: [2][20]u32 = undefined;
    var column: [1]C.Column = undefined;
    for (&parts) |*part| part.names = &names;
    for (0..20) |i| for (&parts, &said, 0..) |*part, *of_part, n| {
        const tile = intTile(n, i, &.{@intCast(100 * n + i)}, &column);
        try part.append(tile, tile.columns, .of(&.{0}), of_part[i..][0..1]);
    };
    const schema = [_]C.Field{
        .{ .name = "text", .meaning = .text, .nullable = true },
        .{ .name = "twice", .meaning = .int128 },
    };
    // The second set is written first, and by nobody for a while: a name whose chunk is missing is no row.
    var written: [2]Rows = undefined;
    written[1] = try parts[1].beside(&schema);
    defer written[1].deinit();
    written[0] = try parts[0].beside(&schema);
    defer written[0].deinit();
    for (&parts, &written) |*from, *to| {
        try t.expectEqual(from.len, to.len);
        const values = from.cells(.int, 0);
        const texts = to.cells(.bytes, 0);
        const twice = to.cells(.wide, 1);
        try t.expect(texts.nulls and !twice.nulls and !values.nulls);
        for (from.runs.items) |run| for (0..run.len) |i| {
            const row = from.number(run.chunk, run.place + i);
            twice.put(row, 2 * values.at(row));
            if (@rem(values.at(row), 3) == 0) texts.putNull(row) else texts.put(row, "lent");
        };
    }
    var all: Rows = try .byName(a, &.{ .bytes, .wide }, 3, names.load(.monotonic), &.{ &written[1], &written[0] });
    defer all.deinit();
    try t.expectEqual(40, all.len);
    try t.expectEqual(0, written[0].len + written[1].len);
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (said, 0..) |of_part, n| {
        const got = try all.gather(arena.allocator(), &of_part);
        for (of_part, 0..) |row, i| {
            const x = 100 * n + i;
            try t.expectEqual(2 * x, @as(usize, @intCast(got.columns[1].data.wide[i])));
            try t.expectEqual(x % 3 != 0, C.isSet(got.columns[0].valid, i));
            try t.expectEqual(x % 3 != 0, all.cells(.bytes, 0).has(row));
        }
    }
    var one: Rows = try .byName(a, &.{ .bytes, .wide }, 3, names.load(.monotonic), &.{});
    defer one.deinit();
    try t.expectEqual(0, one.len);
}

test "engine kept: what is written beside rows is found by their names" {
    try t.checkAllAllocationFailures(t.allocator, writeBeside, .{});
}

fn keepAndGather(a: Allocator) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var tile = try example(arena.allocator(), .some_null);
    tile.len = 300;
    var parts: [2]Rows = undefined;
    parts[0] = try .init(a, &example_lanes, 7);
    defer parts[0].deinit();
    parts[1] = try .init(a, &example_lanes, 7);
    defer parts[1].deinit();
    for (&parts, 0..) |*part, segment| {
        tile.segment = segment;
        appendAll(part, tile) catch |err| {
            // What is there can still be read.
            for (0..example_lanes.len) |column| for (part.runs.items) |run| for (0..run.len) |i| {
                const row = part.number(run.chunk, run.place + i);
                try expectSame(rows.value(tile.columns[column], run.first.row + i), part.value(column, row));
            };
            return err;
        };
    }
    for (&parts) |*part| try part.close();
    var k = try Rows.together(&parts);
    defer k.deinit();
    try t.expectEqual(600, k.len);
}

test "engine kept: without memory nothing is lost, and no row is half there" {
    try t.checkAllAllocationFailures(t.allocator, keepAndGather, .{});
}

test "engine kept: a long text in many rows is refused by the memory there is, also where addresses are short" {
    const long = try t.allocator.alloc(u8, 1 << 20);
    defer t.allocator.free(long);
    @memset(long, 'x');
    const room = try t.allocator.alloc(u8, 6 << 20);
    defer t.allocator.free(room);
    var small: std.heap.FixedBufferAllocator = .init(room);
    var k: Rows = try .init(small.allocator(), &.{.bytes}, 12);
    defer k.deinit();
    var each: [4096]u32 = undefined;
    for (&each, 0..) |*lane, i| lane.* = @intCast(i);
    var texts: [4096]C.Text = @splat("short");
    const tile: C.Tile = .{ .len = texts.len, .columns = &.{.{ .data = .{ .bytes = &texts } }} };
    // Each chunk has twice the room of the one before, up to 4096 rows. So the next one takes all of a tile, whose texts
    // are 4 GiB together.
    try k.append(tile, tile.columns, .of(&each), null);
    try k.append(tile, tile.columns, .of(each[first_rows..]), null);
    const before = k.len;
    texts = @splat(long);
    try t.expectError(error.OutOfMemory, k.append(tile, tile.columns, .of(&each), null));
    try t.expectEqual(before, k.len);
}
