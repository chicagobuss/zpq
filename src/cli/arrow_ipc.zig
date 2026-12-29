//! Arrow IPC stream over the column buffers also exported by libzpq.
const std = @import("std");
const zpq = @import("zpq");
const Stdout = @import("stdout.zig").Stdout;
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
    fn write(m: *Metadata, w: *Stdout) !void {
        try m.alignTo(8, 0);
        var prefix: [8]u8 = @splat(0xff);
        std.mem.writeInt(u32, prefix[4..8], @intCast(m.bytes.items.len), .little);
        try w.writeAll(&prefix);
        try w.writeAll(m.bytes.items);
    }
};

const Kind = enum(u8) {
    int = 2, float = 3, binary = 4, utf8 = 5, boolean = 6, decimal = 7, date = 8, time = 9, timestamp = 10, list = 12,
};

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
            'e', 'f', 'g' => .{ .kind = .float, .bits = if (f[0] == 'e') 16 else if (f[0] == 'f') 32 else 64 },
            '+' => if (std.mem.eql(u8, f, "+l")) .{ .kind = .list, .bits = 0 } else error.ArrowTypeNotSupported,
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
            .boolean, .utf8, .binary, .list => return m.table(&.{}, 4, 4),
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
                const v: u16 = if (t.kind != .float) t.unit else if (t.bits == 16) 0 else if (t.bits == 32) 1 else 2;
                m.put(u16, at + 4, v);
                if (t.zone.len != 0) m.link(at + 8, try m.string(t.zone));
                return at;
            },
        }
    }
};

pub const Stream = struct {
    arena: Allocator,
    diag: ?*zpq.core.diag.Diag,
    writer: Stdout,
    types: []Type = &.{},
    rows: usize = 0,
    open: bool = false,
    /// What is made for each batch.
    header: ?std.heap.ArenaAllocator = null,
    /// If `timed`: when the schema was written, 0 until then, and how long all writing took.
    timed: bool = false,
    profiler: ?*zpq.profile.Profiler = null,
    first_ns: i64 = 0,
    sink_ns: u64 = 0,

    pub fn batches(s: *Stream) zpq.engine.arrow.Out {
        return .{ .ctx = s, .schema = fields, .batch = lent };
    }
    fn fields(ptr: *anyopaque, columns: zpq.engine.contract.Schema) !void {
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
    fn begin(s: *Stream, cols: zpq.engine.contract.Schema) !void {
        var m: Metadata = .{ .a = s.arena };
        const msg = try m.message(1);
        const header = try m.table(&.{ 0, 4 }, 8, 4);
        m.link(msg + 8, header);
        const list = try m.vector(cols.len, 4, 4);
        m.link(header + 4, list);
        s.types = try s.arena.alloc(Type, cols.len);
        for (cols, s.types, 0..) |col, *t, i| {
            const fmt = zpq.engine.arrow.format(s.arena, col.meaning) catch |err| {
                zpq.core.diag.Diag.setColumn(s.diag, col.name);
                if (err != error.OutOfMemory) @import("main.zig").diagnosticPrint("zpq query: Arrow output cannot represent column `{s}` ({s})\n", .{ col.name, typeName(col) });
                return err;
            };
            t.* = try Type.fromFormat(fmt);
            const child_fmt = zpq.engine.arrow.childFormat(col.meaning);
            m.link(list + 4 + 4 * i, try encodeField(&m, col.name, col.nullable, t.*, child_fmt));
        }
        try m.write(&s.writer);
        s.open = true;
    }
    fn encodeField(m: *Metadata, name: []const u8, nullable: bool, t: Type, child_fmt: ?[:0]const u8) !usize {
        const at = try m.table(&.{ 4, 8, 9, 12, 0, 16 }, 20, 4);
        m.link(at + 4, try m.string(name));
        m.put(u8, at + 8, @intFromBool(nullable));
        m.put(u8, at + 9, @backingInt(t.kind));
        m.link(at + 12, try t.encode(m));
        const children = try m.vector(@intFromBool(child_fmt != null), 4, 4);
        if (child_fmt) |cf| {
            const ct = try Type.fromFormat(cf);
            m.link(children + 4, try encodeField(m, "item", true, ct, null));
        }
        m.link(at + 16, children);
        return at;
    }
    fn typeName(col: zpq.engine.contract.Field) []const u8 {
        return switch (col.meaning) {
            .interval => "INTERVAL",
            .float_list => col.meaning.name(),
            .float => "FLOAT16",
            else => @tagName(col.meaning),
        };
    }
    fn lent(ptr: *anyopaque, got: zpq.engine.arrow.Batch) !void {
        const s: *Stream = @ptrCast(@alignCast(ptr));
        const began = if (s.timed) zpq.clock.monoNs() else 0;
        const before = s.writer.bytes_written;
        defer s.wrote(began, s.writer.bytes_written - before);
        if (s.header == null) s.header = .init(s.arena);
        _ = s.header.?.reset(.retain_capacity);
        const a = s.header.?.allocator();
        var nodes: std.ArrayList(Node) = try .initCapacity(a, 2 * got.columns.len);
        var spans: std.ArrayList(Span) = try .initCapacity(a, 6 * got.columns.len);
        var body: std.ArrayList([]const u8) = try .initCapacity(a, 12 * got.columns.len);
        var end: usize = 0;
        for (got.columns) |part| {
            nodes.appendAssumeCapacity(.{ .len = got.rows, .nulls = part.nulls });
            for (part.buffers[0..part.count]) |bytes| pushBuf(&spans, &body, &end, bytes);
            if (part.child) |ch| {
                nodes.appendAssumeCapacity(.{ .len = ch.length, .nulls = ch.nulls });
                for (ch.buffers[0..ch.count]) |bytes| pushBuf(&spans, &body, &end, bytes);
            }
        }
        try s.recordHeader(a, got.rows, nodes.items, spans.items, end);
        try s.writer.writeSegments(body.items);
        s.rows += got.rows;
    }
    const Node = struct { len: usize, nulls: usize };
    /// Where a buffer lies in the body of a record batch.
    const Span = struct { at: usize, len: usize };
    /// What goes between two of them.
    const padding: [zpq.engine.arrow.Batch.alignment]u8 = @splat(0);

    fn pushBuf(spans: *std.ArrayList(Span), body: *std.ArrayList([]const u8), end: *usize, bytes: []const u8) void {
        spans.appendAssumeCapacity(.{ .at = end.*, .len = bytes.len });
        const next = std.mem.alignForward(usize, end.* + bytes.len, padding.len);
        body.appendSliceAssumeCapacity(&.{ bytes, padding[0 .. next - end.* - bytes.len] });
        end.* = next;
    }

    /// What comes before a body of so many bytes.
    fn recordHeader(
        s: *Stream,
        a: Allocator,
        rows: usize,
        nodes_in: []const Node,
        spans: []const Span,
        body: usize,
    ) !void {
        var m: Metadata = .{ .a = a };
        const msg = try m.message(3);
        const header = try m.table(&.{ 8, 16, 20 }, 24, 8);
        m.link(msg + 8, header);
        m.put(i64, header + 8, @intCast(rows));
        const nodes = try m.vector(nodes_in.len, 16, 8);
        m.link(header + 16, nodes);
        const buffers = try m.vector(spans.len, 16, 8);
        m.link(header + 20, buffers);
        for (nodes_in, 0..) |node, i| {
            m.put(i64, nodes + 4 + i * 16, @intCast(node.len));
            m.put(i64, nodes + 4 + i * 16 + 8, @intCast(node.nulls));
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

test "Arrow IPC framing and the padding of a record's buffers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var types = [_]Type{.{ .kind = .int, .bits = 8 }};
    var s: Stream = .{ .arena = arena.allocator(), .diag = null, .writer = .{ .sink = &sink.writer }, .types = &types };
    const values = [_]u8{ 10, 0, 30 };
    try Stream.lent(&s, .{ .rows = 3, .columns = &.{.{ .nulls = 1, .buffers = .{ &.{5}, &values, "" }, .count = 2 }} });
    try s.finish();
    const bytes = sink.written();
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff", bytes[0..4]);
    const meta_len = std.mem.readInt(u32, bytes[4..8], .little);
    try std.testing.expectEqual(0, meta_len % 8);
    const body = bytes[8 + meta_len ..];
    const zeros: [62]u8 = @splat(0);
    try std.testing.expectEqualSlices(u8, "\x05\x00" ++ zeros ++ "\x0a\x00\x1e" ++ zeros[0..61], body[0..128]);
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff\x00\x00\x00\x00", body[128..]);
}

test "Arrow IPC empty schema stream has one schema and an end marker" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var s: Stream = .{ .arena = arena.allocator(), .diag = null, .writer = .{ .sink = &sink.writer } };
    try Stream.fields(&s, &.{});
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

test "Arrow IPC list schema and pre-order record batch nodes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var s: Stream = .{ .arena = arena.allocator(), .diag = null, .writer = .{ .sink = &sink.writer } };
    const cols = [_]zpq.engine.contract.Field{
        .{ .name = "id", .meaning = .int32, .nullable = false },
        .{ .name = "v", .meaning = .{ .float_list = .f16 }, .nullable = true },
    };
    try Stream.fields(&s, &cols);
    const ids = std.mem.asBytes(&[_]i32{ 1, 2 });
    const offs = std.mem.asBytes(&[_]i32{ 0, 2, 2 });
    const vals = std.mem.asBytes(&[_]f16{ 1.0, -2.5 });
    try Stream.lent(&s, .{
        .rows = 2,
        .columns = &.{
            .{ .nulls = 0, .buffers = .{ "", ids, "" }, .count = 2 },
            .{
                .nulls = 1,
                .buffers = .{ &.{0b01}, offs, "" },
                .count = 2,
                .child = .{ .length = 2, .nulls = 1, .buffers = .{ &.{0b10}, vals, "" }, .count = 2 },
            },
        },
    });
    try s.finish();
    const bytes = sink.written();
    const s_len = std.mem.readInt(u32, bytes[4..8], .little);
    const rb = bytes[8 + s_len ..];
    try std.testing.expectEqualSlices(u8, "\xff\xff\xff\xff", rb[0..4]);
    const rb_len = std.mem.readInt(u32, rb[4..8], .little);
    const meta = rb[8..][0..rb_len];
    const msg = std.mem.readInt(u32, meta[0..4], .little);
    try std.testing.expectEqual(3, meta[msg + 6]); // MessageHeader.RecordBatch
    const header = msg + 8 + std.mem.readInt(u32, meta[msg + 8 ..][0..4], .little);
    const nodes = header + 16 + std.mem.readInt(u32, meta[header + 16 ..][0..4], .little);
    const bufs = header + 20 + std.mem.readInt(u32, meta[header + 20 ..][0..4], .little);
    try std.testing.expectEqual(@as(u32, 3), std.mem.readInt(u32, meta[nodes..][0..4], .little));
    try std.testing.expectEqual(@as(u32, 6), std.mem.readInt(u32, meta[bufs..][0..4], .little));
    // Third node is the child item array: length=2, null_count=1.
    try std.testing.expectEqual(@as(i64, 2), std.mem.readInt(i64, meta[nodes + 4 + 2 * 16 ..][0..8], .little));
    try std.testing.expectEqual(@as(i64, 1), std.mem.readInt(i64, meta[nodes + 4 + 2 * 16 + 8 ..][0..8], .little));
}
