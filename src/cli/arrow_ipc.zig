//! Arrow IPC stream over the column buffers also exported by libzpq.
const std = @import("std");
const zpq = @import("zpq");
const arrow = @import("arrow_data");
const Col = zpq.core.expr.agg.OutputCol;
const Allocator = std.mem.Allocator;

// Build the small metadata FlatBuffer forwards. Store positions so growing
// the buffer never invalidates a reference. Payload buffers bypass this copy.
const Metadata = struct {
    a: Allocator,
    bytes: std.ArrayList(u8) = .empty,

    fn space(m: *Metadata, n: usize) !usize {
        const at = m.bytes.items.len;
        @memset(try m.bytes.addManyAsSlice(m.a, n), 0);
        return at;
    }
    fn alignTo(m: *Metadata, alignment: usize, prefix: usize) !void {
        const n = m.bytes.items.len + prefix;
        _ = try m.space(std.mem.alignForward(usize, n, alignment) - n);
    }
    fn put(m: *Metadata, comptime T: type, at: usize, v: T) void {
        std.mem.writeInt(T, m.bytes.items[at..][0..@sizeOf(T)], v, .little);
    }
    fn link(m: *Metadata, at: usize, target: usize) void {
        m.put(u32, at, @intCast(target - at));
    }
    fn table(m: *Metadata, fields: []const u16, size: u16, alignment: usize) !usize {
        try m.alignTo(2, 0);
        const len = 4 + fields.len * 2;
        const vt = try m.space(len);
        m.put(u16, vt, @intCast(len));
        m.put(u16, vt + 2, size);
        for (fields, 0..) |field, i| m.put(u16, vt + 4 + i * 2, field);
        try m.alignTo(alignment, 0);
        const at = try m.space(size);
        m.put(i32, at, @intCast(at - vt));
        return at;
    }
    fn vector(m: *Metadata, n: usize, width: usize, alignment: usize) !usize {
        try m.alignTo(@max(alignment, 4), 4);
        const at = try m.space(4 + n * width);
        m.put(u32, at, @intCast(n));
        return at;
    }
    fn string(m: *Metadata, s: []const u8) !usize {
        const at = try m.vector(s.len, 1, 1);
        @memcpy(m.bytes.items[at + 4 ..][0..s.len], s);
        _ = try m.space(1);
        return at;
    }
    fn message(m: *Metadata, kind: u8) !usize {
        _ = try m.space(4);
        const at = try m.table(&.{ 4, 6, 8, 16 }, 24, 8);
        m.link(0, at);
        m.put(u16, at + 4, 4); // MetadataVersion V5
        m.put(u8, at + 6, kind);
        return at;
    }
    fn write(m: *Metadata, w: *zpq.engine.StdoutWriter) !void {
        try m.alignTo(8, 0);
        var prefix: [8]u8 = @splat(0xff);
        std.mem.writeInt(u32, prefix[4..8], @intCast(m.bytes.items.len), .little);
        try w.writeAll(&prefix);
        try w.writeAll(m.bytes.items);
    }
};

const Kind = enum(u8) { int = 2, float = 3, binary = 4, utf8 = 5, boolean = 6, decimal = 7, date = 8, time = 9, timestamp = 10 };

const Type = struct {
    kind: Kind,
    bits: u16,
    signed: bool = false,
    unit: u16 = 0,
    zone: []const u8 = "",
    precision: i32 = 0,
    scale: i32 = 0,

    fn fromFormat(f: []const u8) !Type {
        return switch (f[0]) {
            'c', 'C', 's', 'S', 'i', 'I', 'l', 'L' => .{ .kind = .int, .bits = switch (std.ascii.toLower(f[0])) {
                'c' => 8,
                's' => 16,
                'i' => 32,
                else => 64,
            }, .signed = std.ascii.isLower(f[0]) },
            'f', 'g' => .{ .kind = .float, .bits = if (f[0] == 'f') 32 else 64 },
            'u', 'z' => .{ .kind = if (f[0] == 'u') .utf8 else .binary, .bits = 0 },
            'b' => .{ .kind = .boolean, .bits = 1 },
            'd' => blk: {
                const comma = std.mem.indexOfScalar(u8, f, ',') orelse return error.InvalidDecimal;
                break :blk .{ .kind = .decimal, .bits = 128, .precision = try std.fmt.parseInt(i32, f[2..comma], 10), .scale = try std.fmt.parseInt(i32, f[comma + 1 ..], 10) };
            },
            't' => if (f[1] == 'd') .{ .kind = .date, .bits = 32 } else .{
                .kind = if (f[1] == 's') .timestamp else .time,
                .bits = if (std.mem.eql(u8, f, "ttm")) 32 else 64,
                .unit = switch (f[2]) {
                    'm' => 1,
                    'u' => 2,
                    'n' => 3,
                    else => return error.ArrowTimeUnitNotSupported,
                },
                .zone = if (f[1] == 's') f[4..] else "",
            },
            else => error.ArrowTypeNotSupported,
        };
    }
    fn encode(t: Type, m: *Metadata) !usize {
        switch (t.kind) {
            .boolean, .utf8, .binary => return m.table(&.{}, 4, 4),
            .int, .decimal, .time => {
                const at = try m.table(&.{ 4, 8 }, 12, 4);
                switch (t.kind) {
                    .int => {
                        m.put(i32, at + 4, t.bits);
                        m.put(u8, at + 8, @intFromBool(t.signed));
                    },
                    .decimal => {
                        m.put(i32, at + 4, t.precision);
                        m.put(i32, at + 8, t.scale);
                    },
                    .time => {
                        m.put(u16, at + 4, t.unit);
                        m.put(i32, at + 8, t.bits);
                    },
                    else => unreachable,
                }
                return at;
            },
            .timestamp, .date, .float => {
                const at = try m.table(if (t.zone.len != 0) &.{ 4, 8 } else &.{4}, 12, 4);
                m.put(u16, at + 4, if (t.kind == .float) (if (t.bits == 32) @as(u16, 1) else 2) else t.unit);
                if (t.zone.len != 0) m.link(at + 8, try m.string(t.zone));
                return at;
            },
        }
    }
};

pub const Stream = struct {
    arena: Allocator,
    /// How much a batch of today's engine may take. The new one hands them on in their size.
    cap: usize = 0,
    diag: ?*zpq.core.diag.Diag,
    writer: zpq.engine.StdoutWriter,
    types: []Type = &.{},
    rows: usize = 0,
    open: bool = false,
    /// With the new engine, if `timed`: when the schema was written, 0 until then, and how long all writing took.
    timed: bool = false,
    profiler: ?*zpq.profile.Profiler = null,
    first_ns: i64 = 0,
    sink_ns: u64 = 0,

    pub fn sink(s: *Stream) zpq.engine.ColumnarSink {
        return .{ .ctx = s, .schema_fn = schema, .batch_fn = batch };
    }
    /// The same for the new engine.
    pub fn batches(s: *Stream) zpq.spine.arrow.Out {
        return .{ .ctx = s, .schema = fields, .batch = lent };
    }
    fn schema(ptr: *anyopaque, cols: []const Col) !void {
        return begin(@ptrCast(@alignCast(ptr)), cols);
    }
    fn fields(ptr: *anyopaque, columns: zpq.spine.contract.Schema) !void {
        const s: *Stream = @ptrCast(@alignCast(ptr));
        const began = if (s.timed) zpq.clock.monoNs() else 0;
        const before = s.writer.bytes_written;
        s.first_ns = @intCast(began);
        defer s.wrote(began, s.writer.bytes_written - before);
        return begin(s, columns);
    }
    fn wrote(s: *Stream, began: i128, bytes: u64) void {
        if (!s.timed) return;
        const ended = zpq.clock.monoNs();
        s.sink_ns += @intCast(@max(0, @as(i128, ended) - began));
        zpq.profile.record(zpq.profile.threadOf(s.profiler, .writer), .sink_write, @intCast(began), @intCast(ended), zpq.profile.args(.{bytes}));
    }
    fn begin(s: *Stream, cols: anytype) !void {
        var m: Metadata = .{ .a = s.arena };
        const msg = try m.message(1);
        const header = try m.table(&.{ 0, 4 }, 8, 4);
        m.link(msg + 8, header);
        const list = try m.vector(cols.len, 4, 4);
        m.link(header + 4, list);
        s.types = try s.arena.alloc(Type, cols.len);
        for (cols, s.types, 0..) |col, *t, i| {
            const fmt = arrow.formatOf(s.arena, col) catch |err| {
                zpq.core.diag.Diag.setColumn(s.diag, col.name);
                if (err != error.OutOfMemory) @import("main.zig").diagnosticPrint("zpq query: Arrow output cannot represent column `{s}` ({s})\n", .{ col.name, typeName(col) });
                return err;
            };
            t.* = try Type.fromFormat(fmt);
            const at = try m.table(&.{ 4, 8, 9, 12, 0, 16 }, 20, 4);
            m.link(list + 4 + 4 * i, at);
            m.link(at + 4, try m.string(col.name));
            m.put(u8, at + 8, @intFromBool(col.nullable));
            m.put(u8, at + 9, @backingInt(t.kind));
            m.link(at + 12, try t.encode(&m));
            m.link(at + 16, try m.vector(0, 4, 4));
        }
        try m.write(&s.writer);
        s.open = true;
    }
    fn typeName(col: anytype) []const u8 {
        if (@TypeOf(col) != Col) return switch (col.meaning) {
            .interval => "INTERVAL",
            .float => "FLOAT16",
            else => @tagName(col.meaning),
        };
        return if (col.logical_type) |lt| @tagName(lt) else if (col.converted_type) |ct| @tagName(ct) else @tagName(col.parquet_type);
    }
    fn batch(ptr: *anyopaque, cols: []const Col, lo: usize, hi: usize) !void {
        const s: *Stream = @ptrCast(@alignCast(ptr));
        var at = lo;
        while (at < hi) {
            var end = @min(hi, at + arrow.batch_rows);
            var arr = while (true) {
                var charge: arrow.Charge = .{ .cap = s.cap };
                break arrow.makeArray(cols, at, end, &charge, s.diag) catch |err| {
                    if ((err != error.ResultTooLarge and err != error.ArrowBinaryBatchTooLarge) or end - at == 1) return err;
                    end = at + (end - at) / 2;
                    continue;
                };
            };
            defer arr.release.?(&arr);
            try s.record(arr);
            s.rows += end - at;
            at = end;
        }
    }
    fn record(s: *Stream, arr: arrow.Array) !void {
        var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const nulls = try a.alloc(usize, s.types.len);
        var spans: std.ArrayList(Span) = .empty;
        var data: std.ArrayList([]const u8) = .empty;
        var body: usize = 0;
        const n: usize = @intCast(arr.length);
        for (s.types, nulls, 0..) |t, *null_count, i| {
            const child = arr.children.?[i];
            null_count.* = @intCast(child.null_count);
            for (child.buffers.?[0..@intCast(child.n_buffers)], 0..) |p, j| {
                const size: usize = switch (j) {
                    0 => if (p == null) 0 else (n + 7) / 8,
                    1 => if (t.bits == 0) (n + 1) * 4 else (n * t.bits + 7) / 8,
                    2 => blk: {
                        const offsets: [*]const i32 = @ptrCast(@alignCast(child.buffers.?[1].?));
                        break :blk @intCast(offsets[n]);
                    },
                    else => unreachable,
                };
                try data.append(a, if (p) |addr| @as([*]const u8, @ptrCast(addr))[0..size] else "");
                try spans.append(a, .{ .at = body, .len = size });
                body += std.mem.alignForward(usize, size, 8);
            }
        }
        try s.recordHeader(a, n, nulls, spans.items, body);
        const zeros: [8]u8 = @splat(0);
        for (data.items) |buf| {
            try s.writer.writeAll(buf);
            try s.writer.writeAll(zeros[0 .. std.mem.alignForward(usize, buf.len, 8) - buf.len]);
        }
    }
    fn lent(ptr: *anyopaque, got: zpq.spine.arrow.Batch) !void {
        const s: *Stream = @ptrCast(@alignCast(ptr));
        const began = if (s.timed) zpq.clock.monoNs() else 0;
        const before = s.writer.bytes_written;
        defer s.wrote(began, s.writer.bytes_written - before);
        var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const nulls = try a.alloc(usize, got.columns.len);
        var spans: std.ArrayList(Span) = .empty;
        var end: usize = 0;
        for (got.columns, nulls) |part, *null_count| {
            null_count.* = part.nulls;
            for (part.buffers[0..part.count]) |bytes| {
                try spans.append(a, .{ .at = end, .len = bytes.len });
                end += padded(bytes);
            }
        }
        // Short buffers go out together, or a wide answer would need a call to the system for each of them.
        const some = try a.alloc(u8, @min(end, 64 << 10));
        try s.recordHeader(a, got.rows, nulls, spans.items, end);
        var filled: usize = 0;
        for (got.columns) |part| for (part.buffers[0..part.count]) |bytes| {
            if (filled + padded(bytes) > some.len) {
                try s.writer.writeAll(some[0..filled]);
                filled = 0;
            }
            const long = padded(bytes) > some.len;
            if (long) try s.writer.writeAll(bytes) else @memcpy(some[filled..][0..bytes.len], bytes);
            if (!long) filled += bytes.len;
            const zeros = padded(bytes) - bytes.len;
            @memset(some[filled..][0..zeros], 0);
            filled += zeros;
        };
        try s.writer.writeAll(some[0..filled]);
        s.rows += got.rows;
    }
    /// Where a buffer lies in the body of a record batch.
    const Span = struct { at: usize, len: usize };

    fn padded(bytes: []const u8) usize {
        return std.mem.alignForward(usize, bytes.len, zpq.spine.arrow.Batch.alignment);
    }

    /// What comes before a body of so many bytes.
    fn recordHeader(s: *Stream, a: Allocator, rows: usize, nulls: []const usize, spans: []const Span, body: usize) !void {
        var m: Metadata = .{ .a = a };
        const msg = try m.message(3);
        const header = try m.table(&.{ 8, 16, 20 }, 24, 8);
        m.link(msg + 8, header);
        m.put(i64, header + 8, @intCast(rows));
        const nodes = try m.vector(nulls.len, 16, 8);
        m.link(header + 16, nodes);
        const buffers = try m.vector(spans.len, 16, 8);
        m.link(header + 20, buffers);
        for (nulls, 0..) |null_count, i| {
            m.put(i64, nodes + 4 + i * 16, @intCast(rows));
            m.put(i64, nodes + 4 + i * 16 + 8, @intCast(null_count));
        }
        for (spans, 0..) |span, i| {
            m.put(u64, buffers + 4 + i * 16, span.at);
            m.put(u64, buffers + 4 + i * 16 + 8, span.len);
        }
        m.put(u64, msg + 16, body);
        try m.write(&s.writer);
    }
    pub fn abort(s: *Stream) void {
        if (!s.open) return;
        // EOF at a message boundary is valid IPC. Advertise metadata that never arrives.
        s.writer.writeAll("\xff\xff\xff\xff\x08\x00\x00\x00") catch return;
        s.writer.flush() catch {};
    }
    pub fn finish(s: *Stream) !void {
        const began = if (s.timed) zpq.clock.monoNs() else 0;
        const before = s.writer.bytes_written;
        defer s.wrote(began, s.writer.bytes_written - before);
        try s.writer.writeAll("\xff\xff\xff\xff\x00\x00\x00\x00");
        try s.writer.flush();
        s.open = false;
    }
};

test "Arrow IPC framing and eight-byte record buffer padding" {
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var types = [_]Type{.{ .kind = .int, .bits = 8 }};
    var s: Stream = .{ .arena = std.testing.allocator, .cap = 1024, .diag = null, .writer = .{ .sink = &sink.writer }, .types = &types };
    const values = [_]u8{ 10, 0, 30 };
    var buffers = [_]?*const anyopaque{ &@as(u8, 5), &values };
    var child: arrow.Array = .{ .length = 3, .null_count = 1, .buffers = &buffers, .n_buffers = 2 };
    var children = [_]*arrow.Array{&child};
    try s.record(.{ .length = 3, .n_children = 1, .children = &children });
    try s.finish();
    const bytes = sink.written();
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff", bytes[0..4]);
    const meta_len = std.mem.readInt(u32, bytes[4..8], .little);
    try std.testing.expectEqual(0, meta_len % 8);
    const body = bytes[8 + meta_len ..];
    try std.testing.expectEqualSlices(u8, &.{ 5, 0, 0, 0, 0, 0, 0, 0, 10, 0, 30, 0, 0, 0, 0, 0 }, body[0..16]);
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff\x00\x00\x00\x00", body[16..]);
}

test "Arrow IPC empty schema stream has one schema and an end marker" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var s: Stream = .{ .arena = arena.allocator(), .cap = 1024, .diag = null, .writer = .{ .sink = &sink.writer } };
    try Stream.schema(&s, &.{});
    try s.finish();
    const bytes = sink.written();
    const len = std.mem.readInt(u32, bytes[4..8], .little);
    const meta = bytes[8..][0..len];
    const msg = std.mem.readInt(u32, meta[0..4], .little);
    try std.testing.expectEqual(1, meta[msg + 6]); // MessageHeader.Schema
    const header = msg + 8 + std.mem.readInt(u32, meta[msg + 8 ..][0..4], .little);
    const fields = header + 4 + std.mem.readInt(u32, meta[header + 4 ..][0..4], .little);
    try std.testing.expectEqual(0, std.mem.readInt(u32, meta[fields..][0..4], .little));
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff\x00\x00\x00\x00", bytes[8 + len ..]);
}
