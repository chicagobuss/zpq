//! Wire layout and Dremel row cursor for numeric lists on `.bytes`.
//!
//! Dense rows (including `[]`) are raw little-endian values (`len % W == 0`, always even); rows holding a NULL element
//! use odd length `[0x01][count u32 LE][valid bits][values][pad?]`.
const std = @import("std");
const column_view = @import("parquet/column_view.zig");
const hybrid = @import("parquet/encoding/hybrid_rle.zig");
const json_string = @import("json_string.zig");
const meaning_mod = @import("parquet/meaning.zig");
pub const Float = @import("types.zig").Meaning.Float;

pub inline fn elemWidth(elem: Float) usize {
    return @as(usize, 2) << @intFromEnum(elem);
}

pub const View = struct {
    elem: Float,
    len: usize,
    values: []const u8,
    valid: ?[]const u8,
    pub inline fn isValid(v: View, i: usize) bool {
        const bits = v.valid orelse return true;
        return (bits[i / 8] >> @intCast(i % 8)) & 1 != 0;
    }
};

pub fn parse(elem: Float, bytes: []const u8) error{InvalidBinaryValue}!View {
    const w = elemWidth(elem);
    if (bytes.len & 1 == 0) {
        if (bytes.len % w != 0) return error.InvalidBinaryValue;
        return .{ .elem = elem, .len = bytes.len / w, .values = bytes, .valid = null };
    }
    if (bytes.len < 5 or bytes[0] != 1) return error.InvalidBinaryValue;
    const count: usize = std.mem.readInt(u32, bytes[1..5], .little);
    const bits_len = (count + 7) / 8;
    const val_len = std.math.mul(usize, count, w) catch return error.InvalidBinaryValue;
    const raw = std.math.add(usize, 5 + bits_len, val_len) catch return error.InvalidBinaryValue;
    if (bytes.len != (raw | 1) or ((raw & 1) == 0 and bytes[raw] != 0)) return error.InvalidBinaryValue;
    return .{
        .elem = elem,
        .len = count,
        .values = bytes[5 + bits_len ..][0..val_len],
        .valid = bytes[5..][0..bits_len],
    };
}

pub fn encodeNullable(a: std.mem.Allocator, count: usize, valid_bits: []const u8, values: []const u8) ![]u8 {
    if (count > std.math.maxInt(u32)) return error.UnexpectedPage;
    const raw = 5 + valid_bits.len + values.len;
    const buf = try a.alloc(u8, raw | 1);
    buf[0] = 1;
    std.mem.writeInt(u32, buf[1..5], @intCast(count), .little);
    @memcpy(buf[5..][0..valid_bits.len], valid_bits);
    @memcpy(buf[5 + valid_bits.len ..][0..values.len], values);
    if ((raw & 1) == 0) buf[raw] = 0;
    return buf;
}

pub fn readAt(elem: Float, raw: []const u8, i: usize) f64 {
    return switch (elem) {
        .f16 => @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, raw[i * 2 ..][0..2], .little)))),
        .f32 => @floatCast(@as(f32, @bitCast(std.mem.readInt(u32, raw[i * 4 ..][0..4], .little)))),
        .f64 => @bitCast(std.mem.readInt(u64, raw[i * 8 ..][0..8], .little)),
    };
}

fn checkFinite(elem: Float, raw: []const u8) error{InvalidBinaryValue}!void {
    switch (elem) {
        inline else => |tag| {
            const U = switch (tag) { .f16 => u16, .f32 => u32, .f64 => u64 };
            const exp: U = switch (tag) { .f16 => 0x7c00, .f32 => 0x7f80_0000, .f64 => 0x7ff0_0000_0000_0000 };
            const V = @Vector(32 / @sizeOf(U), U);
            const mask: V = @splat(exp);
            var bad: V = @splat(0);
            var i: usize = 0;
            while (i + 32 <= raw.len) : (i += 32) {
                var v: V = @as(*align(1) const V, @ptrCast(raw.ptr + i)).*;
                if (comptime @import("builtin").cpu.arch.endian() == .big) v = @byteSwap(v);
                bad |= @select(U, (v & mask) == mask, @as(V, @splat(~@as(U, 0))), @as(V, @splat(0)));
            }
            if (@reduce(.Or, bad) != 0) return error.InvalidBinaryValue;
            while (i + @sizeOf(U) <= raw.len) : (i += @sizeOf(U)) {
                if ((std.mem.readInt(U, raw[i..][0..@sizeOf(U)], .little) & exp) == exp)
                    return error.InvalidBinaryValue;
            }
        },
    }
}

pub fn writeJson(writer: anytype, elem: Float, bytes: []const u8) !void {
    const v = try parse(elem, bytes);
    try writer.writeByte('[');
    for (0..v.len) |i| {
        if (i > 0) try writer.writeByte(',');
        if (!v.isValid(i)) {
            try writer.writeAll("null");
        } else if (elem == .f32) {
            const bits = std.mem.readInt(u32, v.values[i * 4 ..][0..4], .little);
            try json_string.writeJsonFloat(writer, @as(f32, @bitCast(bits)));
        } else {
            try json_string.writeJsonFloat(writer, readAt(elem, v.values, i));
        }
    }
    try writer.writeByte(']');
}

pub fn writeCsv(writer: *std.Io.Writer, elem: Float, bytes: []const u8) !void {
    try writer.writeByte('"');
    try writeJson(json_string.CsvQuoting(*std.Io.Writer){ .inner = writer }, elem, bytes);
    try writer.writeByte('"');
}

pub const SliceOpts = struct {
    pub const Mode = enum { lend, copy, levels, skip };
    max_def: u32,
    mode: Mode,
    at_end: bool,
};

fn pushBits(valid: *std.ArrayList(u8), gpa: std.mem.Allocator, at: usize, k: usize, one: bool) !void {
    if (k == 0) return;
    const need = (at + k + 7) / 8;
    if (need > valid.items.len) try valid.appendNTimes(gpa, 0, need - valid.items.len);
    if (one) for (at..at + k) |i| {
        valid.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    };
}

fn DefIter(comptime R: type) type {
    return struct {
        buf: [64]u32 = undefined,
        pos: usize = 0,
        len: usize = 0,

        fn next(it: *@This(), r: R, max: usize, max_def: u32) !struct { value: u32, count: usize } {
            if (it.pos == it.len) {
                if (r.current_def_all_present) return .{ .value = max_def, .count = max };
                const ds = &(r.current_def_stream orelse return error.UnexpectedPage);
                if (ds.takeRleRun(max) catch return error.UnexpectedPage) |run| {
                    if (run.value > max_def) return error.UnexpectedPage;
                    return .{ .value = run.value, .count = run.count };
                }
                const k = @min(max, it.buf.len, ds.packedLeft());
                if (k == 0) return error.UnexpectedPage;
                if ((ds.decode(it.buf[0..k]) catch return error.UnexpectedPage) != k) return error.UnexpectedPage;
                it.pos = 0;
                it.len = k;
            }
            const v = it.buf[it.pos];
            if (v > max_def) return error.UnexpectedPage;
            var end = it.pos + 1;
            while (end < it.len and it.buf[end] == v) end += 1;
            const count = end - it.pos;
            it.pos = end;
            return .{ .value = v, .count = count };
        }
    };
}

/// Piece-and-run cursor over a 3-level Parquet LIST column chunk (`max_rep == 1`).
pub const Cursor = struct {
    info: meaning_mod.ListInfo,
    rep: RepCursor = .{},
    page_rows: usize = 0,
    v2_rows: ?usize = null,
    expected_pages: ?[]const usize = null,
    expected_idx: usize = 0,
    expected_rows: ?usize = null,
    vals: std.ArrayList(u8) = .empty,
    valid: std.ArrayList(u8) = .empty,

    pub fn passExpected(cur: *Cursor, rows: usize) error{IndexDisagrees}!void {
        const exp = cur.expected_pages orelse return;
        if (cur.expected_idx >= exp.len or exp[cur.expected_idx] != rows) return error.IndexDisagrees;
        cur.expected_idx += 1;
    }

    const RepCursor = struct {
        d: hybrid.HybridRleDecoder = .init(&.{}, 1),
        left: usize = 0,
        rle_val: u1 = 0,
        rle_left: usize = 0,
        bits: u64 = 0,
        bit_len: u7 = 0,

        fn ensure(c: *RepCursor) !void {
            if (c.rle_left > 0 or c.bit_len > 0) return;
            if (c.d.takeRleRun(c.left) catch return error.UnexpectedPage) |run| {
                if (run.value > 1) return error.UnexpectedPage;
                c.rle_val = @intCast(run.value);
                c.rle_left = run.count;
                return;
            }
            const nbytes: usize = @min(8, (c.left + 7) / 8, c.d.packedLeft() / 8);
            if (nbytes == 0 or nbytes > c.d.bytes.len - c.d.pos) return error.UnexpectedPage;
            var word: u64 = 0;
            @memcpy(std.mem.asBytes(&word)[0..nbytes], c.d.bytes[c.d.pos..][0..nbytes]);
            c.d.pos += nbytes;
            c.d.remaining_in_run -= nbytes * 8;
            c.bits = std.mem.littleToNative(u64, word);
            c.bit_len = @intCast(@min(c.left, nbytes * 8));
        }

        fn peekBit(c: *RepCursor) !u1 {
            if (c.left == 0) return error.UnexpectedPage;
            try c.ensure();
            return if (c.rle_left > 0) c.rle_val else @truncate(c.bits);
        }

        fn nextBit(c: *RepCursor) !u1 {
            const bit = try c.peekBit();
            c.left -= 1;
            if (c.rle_left > 0) c.rle_left -= 1 else {
                c.bits >>= 1;
                c.bit_len -= 1;
            }
            return bit;
        }

        fn takeOnes(c: *RepCursor) !usize {
            var total: usize = 0;
            while (c.left > 0) {
                while (c.rle_left == 0 and c.bit_len == 0 and @min(c.left, c.d.packedLeft()) >= 64) {
                    if (c.d.bytes.len - c.d.pos < 8) return error.UnexpectedPage;
                    if (std.mem.readInt(u64, c.d.bytes[c.d.pos..][0..8], .little) != ~@as(u64, 0)) break;
                    c.d.pos += 8;
                    c.d.remaining_in_run -= 64;
                    c.left -= 64;
                    total += 64;
                }
                if (c.left == 0) break;
                try c.ensure();
                if (c.rle_left > 0) {
                    if (c.rle_val == 0) break;
                    total += c.rle_left;
                    c.left -= c.rle_left;
                    c.rle_left = 0;
                } else {
                    const take: u7 = @min(c.bit_len, @as(u7, @ctz(~c.bits)));
                    c.bits = if (take == 64) 0 else c.bits >> @intCast(take);
                    c.bit_len -= take;
                    c.left -= take;
                    total += take;
                    if (c.bit_len > 0) break;
                }
            }
            return total;
        }
    };

    pub fn deinit(cur: *Cursor, gpa: std.mem.Allocator) void {
        cur.vals.deinit(gpa);
        cur.valid.deinit(gpa);
    }

    fn loadPage(
        cur: *Cursor,
        sr: anytype,
        r: anytype,
        a: std.mem.Allocator,
        rows: [][]const u8,
        b_start: *?usize,
        upto: usize,
    ) !bool {
        if (cur.v2_rows) |want| if (cur.page_rows != want) return error.UnexpectedPage;
        if (cur.expected_rows) |want| if (cur.page_rows != want) return error.IndexDisagrees;
        if (b_start.*) |from| {
            try sr.copyListBytes(a, rows[from..upto]);
            b_start.* = null;
        }
        while (true) {
            if (!try sr.nextListPage(r)) {
                if (cur.expected_pages) |exp| if (cur.expected_idx != exp.len) return error.IndexDisagrees;
                cur.rep = .{};
                cur.v2_rows = null;
                cur.expected_rows = null;
                cur.page_rows = 0;
                return false;
            }
            cur.v2_rows = r.current_page_v2_rows;
            cur.expected_rows = null;
            cur.page_rows = 0;
            if (cur.expected_pages) |exp| {
                if (cur.expected_idx >= exp.len) return error.IndexDisagrees;
                cur.expected_rows = exp[cur.expected_idx];
                cur.expected_idx += 1;
            }
            if (r.current_page_num_values == 0) {
                if (cur.v2_rows) |want| if (want != 0) return error.UnexpectedPage;
                if (cur.expected_rows) |want| if (want != 0) return error.IndexDisagrees;
                continue;
            }
            cur.rep = .{ .d = .init(r.current_rep_bytes, 1), .left = r.current_page_num_values };
            if (cur.expected_rows) |want| if (want == 0 or (try cur.rep.peekBit()) != 0) return error.IndexDisagrees;
            return true;
        }
    }

    fn appendRun(
        cur: *Cursor,
        r: anytype,
        gpa: std.mem.Allocator,
        count: *usize,
        has_null: *bool,
        want: bool,
        levels_only: bool,
        w: usize,
        present: bool,
        k: usize,
    ) !void {
        if (!levels_only) {
            if (want) {
                const bytes = std.math.mul(usize, k, w) catch return error.UnexpectedPage;
                const dst = try cur.vals.addManyAsSlice(gpa, bytes);
                if (present) {
                    try r.decodeRawBytes(dst, k);
                    if (has_null.*) try pushBits(&cur.valid, gpa, count.*, k, true);
                } else {
                    @memset(dst, 0);
                    if (!has_null.*) {
                        try pushBits(&cur.valid, gpa, 0, count.*, true);
                        has_null.* = true;
                    }
                    try pushBits(&cur.valid, gpa, count.*, k, false);
                }
            } else if (present) try r.decodeRawBytes(null, k) else has_null.* = true;
        }
        count.* += k;
    }

    pub fn nextSlice(
        cur: *Cursor,
        sr: anytype,
        r: anytype,
        a: std.mem.Allocator,
        gpa: std.mem.Allocator,
        n: usize,
        keep: []const u64,
        opts: SliceOpts,
    ) !column_view.Column {
        const p: u32 = @intFromBool(cur.info.outer_opt);
        const w = elemWidth(cur.info.elem);
        const levels_only = opts.mode == .levels;
        const no_vals = levels_only or opts.mode == .skip;
        const rows = try a.alloc([]const u8, if (no_vals) 0 else n);
        var def_out: ?[]u32 = null;
        var b_start: ?usize = null;
        rows: for (0..n) |i| {
            if (cur.rep.left == 0) {
                if (!try cur.loadPage(sr, r, a, rows, &b_start, i))
                    return if (cur.expected_pages != null) error.IndexDisagrees else error.ShortDecode;
            }
            if ((try cur.rep.nextBit()) != 0) return error.UnexpectedPage;
            cur.page_rows += 1;
            if (cur.v2_rows) |exp_rows| if (cur.page_rows > exp_rows) return error.UnexpectedPage;
            if (cur.expected_rows) |exp_rows| if (cur.page_rows > exp_rows) return error.IndexDisagrees;
            const want = !no_vals and (keep.len == 0 or (keep[i / 64] >> @intCast(i % 64)) & 1 != 0);
            var piece = 1 + try cur.rep.takeOnes();
            if (cur.expected_rows) |exp_rows| if (cur.page_rows == exp_rows and cur.rep.left != 0)
                return error.IndexDisagrees;
            const at_last_page = cur.expected_pages != null and cur.expected_idx == cur.expected_pages.?.len;
            const single_page = cur.rep.left > 0 or
                (cur.expected_rows != null and cur.page_rows == cur.expected_rows.? and
                    (!want or at_last_page or i + 1 < n));
            cur.vals.clearRetainingCapacity();
            cur.valid.clearRetainingCapacity();
            var defs: DefIter(@TypeOf(r)) = .{};
            var first = true;
            var count: usize = 0;
            var has_null = false;
            var kind: enum { non_empty, empty, null_list } = .non_empty;
            while (true) {
                while (piece > 0) {
                    const run = try defs.next(r, piece, opts.max_def);
                    if (first and single_page and run.count == piece and run.value == opts.max_def) {
                        if (cur.info.fixed_len) |fl| if (piece != fl) return error.InvalidBinaryValue;
                        if (def_out) |dl| dl[i] = opts.max_def;
                        if (!want) {
                            if (!levels_only) try r.decodeRawBytes(null, piece);
                            if (!no_vals) rows[i] = "";
                        } else if (if (opts.mode == .lend) r.lendRawBytes(piece) else null) |raw| {
                            if (cur.info.fixed_len != null) try checkFinite(cur.info.elem, raw);
                            rows[i] = raw;
                            if (!sr.listPageImmutable(r) and b_start == null) b_start = i;
                        } else {
                            const nbytes = std.math.mul(usize, piece, w) catch return error.UnexpectedPage;
                            const buf = try a.alloc(u8, nbytes);
                            try r.decodeRawBytes(buf, piece);
                            if (cur.info.fixed_len != null) try checkFinite(cur.info.elem, buf);
                            rows[i] = buf;
                        }
                        continue :rows;
                    }
                    if (run.value <= p) {
                        if (!first or count != 0 or piece != 1) return error.UnexpectedPage;
                        kind = if (run.value < p) .null_list else .empty;
                        piece -= 1;
                        break;
                    }
                    try cur.appendRun(
                        r,
                        gpa,
                        &count,
                        &has_null,
                        want,
                        levels_only,
                        w,
                        run.value == opts.max_def,
                        run.count,
                    );
                    piece -= run.count;
                    first = false;
                }
                if (cur.rep.left == 0) {
                    if (cur.expected_rows) |exp_rows| {
                        if (cur.page_rows != exp_rows) return error.IndexDisagrees;
                        if (!want or at_last_page or i + 1 < n) break;
                    }
                    if (!try cur.loadPage(sr, r, a, rows, &b_start, i)) break;
                }
                if ((try cur.rep.peekBit()) == 0) break;
                if (kind != .non_empty) return error.UnexpectedPage;
                _ = try cur.rep.nextBit();
                piece = 1 + try cur.rep.takeOnes();
            }
            if (cur.info.fixed_len) |fl| if (kind != .null_list) {
                if (kind != .non_empty or has_null or count != fl) return error.InvalidBinaryValue;
                if (want) try checkFinite(cur.info.elem, cur.vals.items);
            };
            if (kind == .null_list and opts.mode != .skip) {
                if (def_out == null) {
                    const dl = try a.alloc(u32, n);
                    @memset(dl[0..i], opts.max_def);
                    def_out = dl;
                }
                def_out.?[i] = 0;
            } else if (def_out) |dl| dl[i] = opts.max_def;
            if (!no_vals) rows[i] = if (!want or kind != .non_empty) "" else if (!has_null)
                try a.dupe(u8, cur.vals.items)
            else
                try encodeNullable(a, count, cur.valid.items, cur.vals.items);
        }
        if (cur.rep.left == 0) {
            if (cur.v2_rows) |want| if (cur.page_rows != want) return error.UnexpectedPage;
            if (cur.expected_rows) |want| if (cur.page_rows != want) return error.IndexDisagrees;
        }
        if (opts.at_end) {
            const bad = if (cur.expected_pages != null) error.IndexDisagrees else error.UnexpectedPage;
            if (cur.rep.left != 0) return bad;
            if (try cur.loadPage(sr, r, a, rows, &b_start, n)) return bad;
        }
        return .{ .string = .{
            .values = rows,
            .def_levels = def_out,
            .max_def = opts.max_def,
            .has_nulls = def_out != null,
            .levels_only_rows = if (levels_only) n else 0,
        } };
    }
};

test "float_list: wire layout round-trip, corruption checks, and JSON/CSV formatting" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Dense empty and f32 values.
    const empty = try parse(.f32, "");
    try t.expectEqual(@as(usize, 0), empty.len);
    try t.expectError(error.InvalidBinaryValue, parse(.f32, "12"));
    try t.expectError(error.InvalidBinaryValue, parse(.f32, &.{ 0, 0, 0, 0, 0 }));
    try t.expectError(error.InvalidBinaryValue, parse(.f32, &.{ 1, 0, 0 }));

    const vals_f32 = [_]f32{ 1.0, 0.0, std.math.nan(f32), std.math.inf(f32), -std.math.inf(f32) };
    const bits_even = [_]u8{0b11101};
    const enc = try encodeNullable(a, vals_f32.len, &bits_even, std.mem.sliceAsBytes(&vals_f32));
    try t.expectEqual(@as(usize, 1), enc.len & 1);
    const view = try parse(.f32, enc);
    try t.expectEqual(@as(usize, 5), view.len);
    try t.expect(view.isValid(0) and !view.isValid(1) and view.isValid(2));
    var bad_pad = try a.dupe(u8, enc);
    bad_pad[bad_pad.len - 1] = 1;
    try t.expectError(error.InvalidBinaryValue, parse(.f32, bad_pad));

    var jw: std.Io.Writer.Allocating = .init(a);
    try writeJson(&jw.writer, .f32, enc);
    try t.expectEqualStrings("[1,null,\"NaN\",\"Infinity\",\"-Infinity\"]", jw.written());

    var cw: std.Io.Writer.Allocating = .init(a);
    try writeCsv(&cw.writer, .f32, enc);
    try t.expectEqualStrings("\"[1,null,\"\"NaN\"\",\"\"Infinity\"\",\"\"-Infinity\"\"]\"", cw.written());

    // Regression: subnormal f64 exceeds 256 bytes formatted with `{d}` inside CsvQuoting.
    const tiny = [_]f64{1e-310};
    var cw64: std.Io.Writer.Allocating = .init(a);
    try writeCsv(&cw64.writer, .f64, std.mem.sliceAsBytes(&tiny));
    try t.expect(cw64.written().len > 256);

    const h = [_]f16{-2.5};
    var jh: std.Io.Writer.Allocating = .init(a);
    try writeJson(&jh.writer, .f16, std.mem.sliceAsBytes(&h));
    try t.expectEqualStrings("[-2.5]", jh.written());

    // RepCursor bit-packed word boundaries: 64+ consecutive ones, non-multiple-of-8 tail, and truncation.
    const rep_stream = [_]u8{
        0x15, // bit-packed header: 10 groups = 80 values (10 bytes)
        0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x00,
    };
    var rc: Cursor.RepCursor = .{ .d = .init(&rep_stream, 1), .left = 70 };
    try t.expectEqual(@as(u1, 0), try rc.nextBit());
    try t.expectEqual(@as(usize, 67), try rc.takeOnes());
    try t.expectEqual(@as(u1, 0), try rc.nextBit());
    try t.expectEqual(@as(u1, 0), try rc.nextBit());
    try t.expectEqual(@as(usize, 0), rc.left);
    var trunc: Cursor.RepCursor = .{ .d = .init(rep_stream[0..3], 1), .left = 70 };
    try t.expectError(error.UnexpectedPage, trunc.nextBit());

    // Fast u64 all-ones word scan: multi-word run, exact 64-bit boundary EOF, and truncation mid-run.
    const ones24: [24]u8 = @splat(0xff);
    const ones16: [16]u8 = @splat(0xff);
    const multi_stream = [_]u8{0x33} ++ ones24 ++ [_]u8{0x07}; // 25 groups = 200 values
    var mc: Cursor.RepCursor = .{ .d = .init(&multi_stream, 1), .left = 196 };
    try t.expectEqual(@as(usize, 195), try mc.takeOnes());
    try t.expectEqual(@as(u1, 0), try mc.nextBit());
    try t.expectEqual(@as(usize, 0), mc.left);
    const exact_stream = [_]u8{0x21} ++ ones16;
    var exact_eof: Cursor.RepCursor = .{ .d = .init(&exact_stream, 1), .left = 128 };
    try t.expectEqual(@as(usize, 128), try exact_eof.takeOnes());
    try t.expectEqual(@as(usize, 0), exact_eof.left);
    var fast_trunc: Cursor.RepCursor = .{ .d = .init(exact_stream[0..10], 1), .left = 128 };
    try t.expectError(error.UnexpectedPage, fast_trunc.takeOnes());
}

test "float_list: checkFinite rejects NaN, +Inf, and -Inf at first, middle, and last elements for all widths" {
    const t = std.testing;
    const n: usize = 19; // 16 elements in 32-byte vector chunks + 3 tail elements for every width.
    inline for (.{ .{ Float.f16, f16, u16 }, .{ Float.f32, f32, u32 }, .{ Float.f64, f64, u64 } }) |spec| {
        const tag = spec[0];
        const F = spec[1];
        const U = spec[2];
        const w = @sizeOf(F);
        // Offset by 1 byte so the slice is unaligned, matching lent Parquet page buffers.
        var storage: [1 + n * w]u8 = undefined;
        const bytes = storage[1..];
        const writeAt = struct {
            fn put(dst: []u8, idx: usize, val: F) void {
                std.mem.writeInt(U, dst[idx * w ..][0..w], @bitCast(val), .little);
            }
        }.put;
        for (0..n) |i| writeAt(bytes, i, @as(F, @floatFromInt(i)) - 9.0);
        writeAt(bytes, 0, -0.0);
        writeAt(bytes, 1, std.math.floatTrueMin(F));
        writeAt(bytes, n - 2, -std.math.floatMax(F));
        writeAt(bytes, n - 1, std.math.floatMax(F));
        try checkFinite(tag, bytes);
        try checkFinite(tag, bytes[0..0]);

        for ([_]F{ std.math.nan(F), std.math.inf(F), -std.math.inf(F) }) |bad| {
            for ([_]usize{ 0, n / 2, n - 1 }) |pos| {
                const saved = bytes[pos * w ..][0..w].*;
                writeAt(bytes, pos, bad);
                try t.expectError(error.InvalidBinaryValue, checkFinite(tag, bytes));
                @memcpy(bytes[pos * w ..][0..w], &saved);
            }
        }
        try checkFinite(tag, bytes);
    }
}
