//! Arrow C Data/Stream ABI. Only independent C-heap storage crosses this boundary.
const std = @import("std");
const zpq = @import("zpq");
const Col = zpq.core.expr.agg.OutputCol;
const Batch = zpq.spine.arrow.Batch;
const gpa = std.heap.c_allocator;
const c = std.c;

pub const Schema = extern struct {
    format: ?[*:0]const u8 = null,
    name: ?[*:0]const u8 = null,
    metadata: ?[*]const u8 = null,
    flags: i64 = 0,
    n_children: i64 = 0,
    children: ?[*]*Schema = null,
    dictionary: ?*Schema = null,
    release: ?*const fn (*Schema) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};
pub const Array = extern struct {
    length: i64 = 0,
    null_count: i64 = 0,
    offset: i64 = 0,
    n_buffers: i64 = 0,
    n_children: i64 = 0,
    buffers: ?[*]?*const anyopaque = null,
    children: ?[*]*Array = null,
    dictionary: ?*Array = null,
    release: ?*const fn (*Array) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};
pub const Stream = extern struct {
    get_schema: ?*const fn (*Stream, *Schema) callconv(.c) c_int = null,
    get_next: ?*const fn (*Stream, *Array) callconv(.c) c_int = null,
    get_last_error: ?*const fn (*Stream) callconv(.c) ?[*:0]const u8 = null,
    release: ?*const fn (*Stream) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};

fn dupeZ(a: std.mem.Allocator, s: []const u8) ![:0]u8 {
    return a.dupeSentinel(u8, s, 0);
}

const Storage = struct {
    arena: std.heap.ArenaAllocator = .init(gpa),
    fn create() !*Storage {
        const p = try gpa.create(Storage);
        p.* = .{};
        return p;
    }
    fn destroy(self: *Storage) void {
        self.arena.deinit();
        gpa.destroy(self);
    }
};

fn releaseSchema(s: *Schema) callconv(.c) void {
    if (s.release == null) return;
    for (0..@intCast(s.n_children)) |i| {
        const child = s.children.?[i];
        if (child.release) |f| f(child);
    }
    const own: *Storage = @ptrCast(@alignCast(s.private_data.?));
    s.release = null;
    s.private_data = null;
    own.destroy();
}
fn releaseArray(a: *Array) callconv(.c) void {
    if (a.release == null) return;
    for (0..@intCast(a.n_children)) |i| {
        const child = a.children.?[i];
        if (child.release) |f| f(child);
    }
    const own: *Storage = @ptrCast(@alignCast(a.private_data.?));
    a.release = null;
    a.private_data = null;
    own.destroy();
}

fn logical(col: Col) ?zpq.core.schema.LogicalType {
    const elem: zpq.core.schema.SchemaElement = .{
        .name = col.name,
        .type = col.parquet_type,
        .type_length = col.type_length,
        .repetition_type = null,
        .num_children = null,
        .scale = if (col.dec) |d| d.scale else null,
        .precision = if (col.dec) |d| d.precision else null,
        .field_id = null,
        .logical_type = col.logical_type,
        .converted_type = col.converted_type,
    };
    return elem.effectiveLogicalType();
}

pub fn format(alloc: std.mem.Allocator, col: Col) ![:0]const u8 {
    switch (col.col) {
        inline else => |v| if (v.max_rep > 0) return error.ArrowNestedNotSupported,
    }
    if (col.parquet_type == .INT96) return dupeZ(alloc, "tsn:UTC");
    if (col.dec) |d| {
        if (d.precision > 38) return error.ArrowDecimalPrecisionNotSupported;
        return std.fmt.allocPrintSentinel(alloc, "d:{d},{d}", .{ d.precision, d.scale }, 0);
    }
    if (logical(col)) |lt| switch (lt) {
        .INTEGER => |v| return dupeZ(alloc, switch (v.bitWidth) {
            8 => if (v.isSigned) "c" else "C",
            16 => if (v.isSigned) "s" else "S",
            32 => if (v.isSigned) "i" else "I",
            64 => if (v.isSigned) "l" else "L",
            else => return error.ArrowIntegerWidthNotSupported,
        }),
        .DATE => return dupeZ(alloc, "tdD"),
        .TIMESTAMP => |v| return std.fmt.allocPrintSentinel(alloc, "ts{s}:{s}", .{
            switch (v.unit) {
                .MILLIS => "m",
                .MICROS => "u",
                .NANOS => "n",
            },
            if (v.isAdjustedToUTC) "UTC" else "",
        }, 0),
        .TIME => |v| return dupeZ(alloc, switch (v.unit) {
            .MILLIS => "ttm",
            .MICROS => "ttu",
            .NANOS => "ttn",
        }),
        .STRING, .ENUM, .JSON => return dupeZ(alloc, "u"),
        .BSON, .UUID => return dupeZ(alloc, "z"),
        else => return error.ArrowLogicalTypeNotSupported,
    };
    return dupeZ(alloc, switch (col.parquet_type) {
        .INT32 => "i",
        .INT64 => "l",
        .FLOAT => "f",
        .DOUBLE => "g",
        .BOOLEAN => "b",
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => "z",
        .INT96 => unreachable,
    });
}

/// The letters for a column of either engine.
pub fn formatOf(alloc: std.mem.Allocator, column: anytype) ![:0]const u8 {
    return if (@TypeOf(column) == Col) format(alloc, column) else zpq.spine.arrow.format(alloc, column.meaning);
}

/// `cols`: the columns of an answer, from either engine.
pub fn makeSchema(cols: anytype) !Schema {
    const own = try Storage.create();
    var out: Schema = .{ .format = "+s", .release = releaseSchema, .private_data = own };
    errdefer releaseSchema(&out);
    const a = own.arena.allocator();
    const children = try a.alloc(*Schema, cols.len);
    out.children = children.ptr;
    for (cols) |col| {
        const child = try a.create(Schema);
        const co = try Storage.create();
        child.* = .{ .release = releaseSchema, .private_data = co, .flags = if (col.nullable) 2 else 0 };
        children[@intCast(out.n_children)] = child;
        out.n_children += 1;
        child.format = (try formatOf(co.arena.allocator(), col)).ptr;
        child.name = (try dupeZ(co.arena.allocator(), col.name)).ptr;
    }
    return out;
}

fn cloneSchema(src: Schema) !Schema {
    const own = try Storage.create();
    var out: Schema = .{ .release = releaseSchema, .private_data = own, .flags = src.flags };
    errdefer releaseSchema(&out);
    const a = own.arena.allocator();
    out.format = (try dupeZ(a, std.mem.span(src.format.?))).ptr;
    if (src.name) |name| out.name = (try dupeZ(a, std.mem.span(name))).ptr;
    const children = try a.alloc(*Schema, @intCast(src.n_children));
    out.children = children.ptr;
    for (0..@intCast(src.n_children)) |i| {
        const child = try a.create(Schema);
        child.* = try cloneSchema(src.children.?[i].*);
        children[i] = child;
        out.n_children += 1;
    }
    return out;
}

pub const batch_rows = 1 << 16;

pub const Charge = struct {
    bytes: usize = 0,
    cap: usize,
    fn add(self: *Charge, n: usize) !void {
        if (n > self.cap -| self.bytes) return error.ResultTooLarge;
        self.bytes += n;
    }
};

fn value(v: anytype, row: usize) @TypeOf(v.values[0]) {
    return if (v.codes) |codes| v.dict[codes[row]] else v.values[row];
}
fn integer(col: Col, row: usize) !i128 {
    const unsigned = if (logical(col)) |lt| lt == .INTEGER and !lt.INTEGER.isSigned else false;
    return switch (col.col) {
        .i32 => |v| if (unsigned) @as(u32, @bitCast(value(v, row))) else value(v, row),
        .i64 => |v| if (unsigned) @as(u64, @bitCast(value(v, row))) else value(v, row),
        .i128 => |v| value(v, row),
        .boolean => |v| @intFromBool(value(v, row)),
        else => error.ArrowTypeMismatch,
    };
}

fn fixed(comptime T: type, a: std.mem.Allocator, col: Col, lo: usize, hi: usize, charge: *Charge) !?*const anyopaque {
    try charge.add((hi - lo) * @sizeOf(T));
    const vals = try a.alloc(T, hi - lo);
    for (vals, lo..) |*dst, row| {
        dst.* = 0;
        if (zpq.core.expr.agg.isRowNull(col.col, row)) continue;
        if (@typeInfo(T) == .float) {
            dst.* = switch (col.col) {
                .f32 => |v| @floatCast(value(v, row)),
                .f64 => |v| @floatCast(value(v, row)),
                else => return error.ArrowTypeMismatch,
            };
        } else dst.* = std.math.cast(T, try integer(col, row)) orelse return error.ArrowIntegerOverflow;
    }
    return vals.ptr;
}

/// Rows `lo..hi` of `col` as an Arrow validity bitmap (LSB-first, a bit set for a present row), built 64 rows a word
/// in one pass over the levels, and the nulls among them by popcount. No words, and nothing charged, when no row is
/// null. The bitmap is charged before it is allocated, so a result over its limit is ResultTooLarge, never a failed
/// allocation; the words before the first null are all present.
fn validity(
    a: std.mem.Allocator,
    col: @FieldType(Col, "col"),
    lo: usize,
    hi: usize,
    charge: *Charge,
) !struct { words: ?[]u64, nulls: usize } {
    const levels: []const u32, const max_def: u32 = switch (col) {
        inline else => |v| .{ v.def_levels orelse return .{ .words = null, .nulls = 0 }, v.max_def },
    };
    const rows = levels[lo..hi];
    const n_words = rows.len / 64 + @intFromBool(rows.len % 64 != 0);
    var first: usize = 0;
    while (first < n_words and @popCount(presentBits(rows, first, max_def)) == wordRows(rows, first)) first += 1;
    if (first == n_words) return .{ .words = null, .nulls = 0 };
    // Charged as the (n + 7) / 8 bytes Arrow reads, however the bits were built.
    try charge.add((rows.len + 7) / 8);
    const words = try a.alloc(u64, n_words);
    @memset(words[0..first], ~@as(u64, 0));
    var present = first * 64;
    for (words[first..], first..) |*w, k| {
        w.* = presentBits(rows, k, max_def);
        present += @popCount(w.*);
    }
    return .{ .words = words, .nulls = rows.len - present };
}

fn wordRows(rows: []const u32, k: usize) usize {
    return @min(64, rows.len - k * 64);
}

/// Word `k` of the validity bitmap of `rows`. A level below max_def is a null, as `isRowNull` reads it.
fn presentBits(rows: []const u32, k: usize, max_def: u32) u64 {
    const L = 16;
    const top: @Vector(L, u32) = @splat(max_def);
    const span = rows[k * 64 ..][0..wordRows(rows, k)];
    var bits: u64 = 0;
    var j: usize = 0;
    while (j + L <= span.len) : (j += L) {
        const m: u16 = @bitCast(@as(@Vector(L, u32), span[j..][0..L].*) >= top);
        bits |= @as(u64, m) << @intCast(j);
    }
    while (j < span.len) : (j += 1) bits |= @as(u64, @intFromBool(span[j] >= max_def)) << @intCast(j);
    return bits;
}

/// An array of `rows` rows with room for `cols` columns, and none of them there yet.
fn structOf(rows: usize, cols: usize) !Array {
    const own = try Storage.create();
    errdefer own.destroy();
    const a = own.arena.allocator();
    const buffers = try a.alloc(?*const anyopaque, 1);
    buffers[0] = null;
    return .{
        .length = @intCast(rows),
        .n_buffers = 1,
        .buffers = buffers.ptr,
        .children = (try a.alloc(*Array, cols)).ptr,
        .release = releaseArray,
        .private_data = own,
    };
}

/// The next column, which owns what comes from the allocator.
fn addColumn(out: *Array) !struct { *Array, std.mem.Allocator } {
    const own: *Storage = @ptrCast(@alignCast(out.private_data.?));
    const child = try own.arena.allocator().create(Array);
    const co = try Storage.create();
    child.* = .{ .length = out.length, .release = releaseArray, .private_data = co };
    out.children.?[@intCast(out.n_children)] = child;
    out.n_children += 1;
    return .{ child, co.arena.allocator() };
}

/// A batch of the new engine with storage of its own: that one is only lent.
pub fn copyOf(batch: Batch, charge: *Charge) !Array {
    var out = try structOf(batch.rows, batch.columns.len);
    errdefer releaseArray(&out);
    for (batch.columns) |part| {
        const child, const a = try addColumn(&out);
        const buffers = try a.alloc(?*const anyopaque, part.count);
        for (buffers, part.buffers[0..part.count], 0..) |*to, span, i| {
            // Without its first buffer a column has a value in every row. The others are there even if they are empty.
            if (i == 0 and span.len == 0) {
                to.* = null;
                continue;
            }
            try charge.add(span.len);
            const bytes = try a.alignedAlloc(u8, .fromByteUnits(Batch.alignment), span.len);
            @memcpy(bytes, span.of(batch.body));
            to.* = bytes.ptr;
        }
        child.null_count = @intCast(part.nulls);
        child.n_buffers = @intCast(part.count);
        child.buffers = buffers.ptr;
    }
    return out;
}

pub fn makeArray(cols: []const Col, lo: usize, hi: usize, charge: *Charge, diag: ?*zpq.core.diag.Diag) !Array {
    const n = hi - lo;
    var out = try structOf(n, cols.len);
    errdefer releaseArray(&out);
    for (cols) |col| {
        const child, const ca = try addColumn(&out);
        const f = try format(ca, col);
        const strings = f[0] == 'z' or f[0] == 'u';
        const buffers = try ca.alloc(?*const anyopaque, if (strings) 3 else 2);
        @memset(buffers, null);
        child.n_buffers = @intCast(buffers.len);
        child.buffers = buffers.ptr;
        const valid = try validity(ca, col.col, lo, hi, charge);
        child.null_count = @intCast(valid.nulls);
        if (valid.words) |w| buffers[0] = w.ptr;
        if (strings) {
            const v = switch (col.col) {
                .string => |v| v,
                else => return error.ArrowTypeMismatch,
            };
            var len: usize = 0;
            for (lo..hi) |row| if (!zpq.core.expr.agg.isRowNull(col.col, row)) {
                const str = value(v, row);
                if (f[0] == 'u' and !std.unicode.utf8ValidateSlice(str)) {
                    zpq.core.diag.Diag.setColumn(diag, col.name);
                    return error.InvalidUtf8;
                }
                len = std.math.add(usize, len, str.len) catch return error.ResultTooLarge;
            };
            if (len > std.math.maxInt(i32)) return error.ArrowBinaryBatchTooLarge;
            try charge.add((n + 1) * 4);
            try charge.add(len);
            const offsets = try ca.alloc(i32, n + 1);
            const data = try ca.alloc(u8, len);
            var at: usize = 0;
            offsets[0] = 0;
            for (lo..hi, 0..) |row, i| {
                if (!zpq.core.expr.agg.isRowNull(col.col, row)) {
                    const str = value(v, row);
                    @memcpy(data[at..][0..str.len], str);
                    at += str.len;
                }
                offsets[i + 1] = @intCast(at);
            }
            buffers[1] = offsets.ptr;
            buffers[2] = data.ptr;
        } else if (f[0] == 'b') {
            try charge.add((n + 7) / 8);
            const bits = try ca.alloc(u8, (n + 7) / 8);
            @memset(bits, 0);
            for (lo..hi, 0..) |row, i| if (!zpq.core.expr.agg.isRowNull(col.col, row) and try integer(col, row) != 0) {
                bits[i / 8] |= @as(u8, 1) << @intCast(i % 8);
            };
            buffers[1] = bits.ptr;
        } else buffers[1] = switch (f[0]) {
            'c' => try fixed(i8, ca, col, lo, hi, charge),
            'C' => try fixed(u8, ca, col, lo, hi, charge),
            's' => try fixed(i16, ca, col, lo, hi, charge),
            'S' => try fixed(u16, ca, col, lo, hi, charge),
            'i' => try fixed(i32, ca, col, lo, hi, charge),
            'I' => try fixed(u32, ca, col, lo, hi, charge),
            'l' => try fixed(i64, ca, col, lo, hi, charge),
            'L' => try fixed(u64, ca, col, lo, hi, charge),
            'f' => try fixed(f32, ca, col, lo, hi, charge),
            'g' => try fixed(f64, ca, col, lo, hi, charge),
            'd' => try fixed(i128, ca, col, lo, hi, charge),
            't' => if (std.mem.eql(u8, f, "tdD") or std.mem.eql(u8, f, "ttm")) try fixed(i32, ca, col, lo, hi, charge) else try fixed(i64, ca, col, lo, hi, charge),
            else => return error.ArrowTypeNotSupported,
        };
    }
    return out;
}

/// One bounded producer slot. Exported batches own their storage, so retaining one never stalls the next pull.
pub const State = struct {
    context: *anyopaque,
    body: []u8,
    producer: *const fn (*State) void,
    thread: ?std.Thread = null,
    lock: c.pthread_mutex_t = .{},
    cond: c.pthread_cond_t = .{},
    schema: ?Schema = null,
    pending: ?Array = null,
    done: bool = false,
    cancelled: bool = false,
    failure: ?[:0]u8 = null,
    code: c_int = 0,
    charge: Charge,

    pub fn sink(self: *State) zpq.engine.ColumnarSink {
        return .{ .ctx = self, .schema_fn = schemaFn, .batch_fn = batchFn };
    }
    /// The same for the new engine.
    pub fn batches(self: *State) zpq.spine.arrow.Out {
        return .{ .ctx = self, .schema = fieldsFn, .batch = lentFn };
    }
    pub fn stream(self: *State) Stream {
        return .{ .get_schema = getSchema, .get_next = getNext, .get_last_error = lastError, .release = release, .private_data = self };
    }
    fn schemaFn(ptr: *anyopaque, cols: []const Col) !void {
        return announce(@ptrCast(@alignCast(ptr)), try makeSchema(cols));
    }
    fn fieldsFn(ptr: *anyopaque, fields: zpq.spine.contract.Schema) !void {
        return announce(@ptrCast(@alignCast(ptr)), try makeSchema(fields));
    }
    fn announce(self: *State, made: Schema) !void {
        var schema = made;
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (self.cancelled) {
            releaseSchema(&schema);
            return error.Cancelled;
        }
        self.schema = schema;
        _ = c.pthread_cond_broadcast(&self.cond);
    }
    fn batchFn(ptr: *anyopaque, cols: []const Col, lo: usize, hi: usize) !void {
        const self: *State = @ptrCast(@alignCast(ptr));
        var at = lo;
        while (at < hi) {
            const end = @min(hi, at + batch_rows);
            try self.awaitRoom();
            try self.offer(try makeArray(cols, at, end, &self.charge, null));
            at = end;
        }
    }
    fn lentFn(ptr: *anyopaque, batch: Batch) !void {
        const self: *State = @ptrCast(@alignCast(ptr));
        try self.awaitRoom();
        try self.offer(try copyOf(batch, &self.charge));
    }
    /// Until the reader has taken the batch before: only then is the next one made.
    fn awaitRoom(self: *State) !void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        while (self.pending != null and !self.cancelled) _ = c.pthread_cond_wait(&self.cond, &self.lock);
        if (self.cancelled) return error.Cancelled;
    }
    fn offer(self: *State, made: Array) !void {
        var array = made;
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (self.cancelled) {
            releaseArray(&array);
            return error.Cancelled;
        }
        self.pending = array;
        _ = c.pthread_cond_broadcast(&self.cond);
    }
    pub fn finish(self: *State, message: ?[]const u8, oom: bool) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (message) |m| {
            self.failure = dupeZ(gpa, m) catch null;
            self.code = if (oom) @backingInt(c.E.NOMEM) else @backingInt(c.E.IO);
        }
        self.done = true;
        _ = c.pthread_cond_broadcast(&self.cond);
    }
    fn get(s: *Stream) *State {
        return @ptrCast(@alignCast(s.private_data.?));
    }
    fn getSchema(s: *Stream, out: *Schema) callconv(.c) c_int {
        out.* = .{};
        const self = get(s);
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        while (self.schema == null and !self.done) _ = c.pthread_cond_wait(&self.cond, &self.lock);
        if (self.schema) |schema| {
            out.* = cloneSchema(schema) catch return @backingInt(c.E.NOMEM);
            return 0;
        }
        return if (self.code != 0) self.code else @backingInt(c.E.IO);
    }
    fn getNext(s: *Stream, out: *Array) callconv(.c) c_int {
        out.* = .{};
        const self = get(s);
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        while (self.pending == null and !self.done) _ = c.pthread_cond_wait(&self.cond, &self.lock);
        if (self.pending) |array| {
            out.* = array;
            self.pending = null;
            _ = c.pthread_cond_broadcast(&self.cond);
            return 0;
        }
        return self.code;
    }
    fn lastError(s: *Stream) callconv(.c) ?[*:0]const u8 {
        return if (get(s).failure) |v| v.ptr else null;
    }
    fn release(s: *Stream) callconv(.c) void {
        const self = get(s);
        _ = c.pthread_mutex_lock(&self.lock);
        self.cancelled = true;
        _ = c.pthread_cond_broadcast(&self.cond);
        _ = c.pthread_mutex_unlock(&self.lock);
        if (self.thread) |t| t.join();
        if (self.schema) |*schema| releaseSchema(schema);
        if (self.pending) |*array| releaseArray(array);
        if (self.failure) |v| gpa.free(v);
        gpa.free(self.body);
        _ = c.pthread_cond_destroy(&self.cond);
        _ = c.pthread_mutex_destroy(&self.lock);
        gpa.destroy(self);
        s.release = null;
        s.private_data = null;
    }
};

test "Arrow validity bits are the rows isRowNull reads present, at any row window" {
    var prng = std.Random.DefaultPrng.init(0xa770);
    const rnd = prng.random();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    for (0..400) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const a = arena_state.allocator();
        const n = rnd.uintLessThan(usize, 700);
        const max_def: u32 = 1 + rnd.uintLessThan(u32, 3);
        const levels = try a.alloc(u32, n);
        // Every row present a quarter of the time: then no words are allocated.
        for (levels) |*l| l.* = if (iter % 4 == 0) max_def else rnd.uintAtMost(u32, max_def);
        const values = try a.alloc(i64, n);
        @memset(values, 0);
        const col: @FieldType(Col, "col") = .{ .i64 = .{ .values = values, .def_levels = levels, .max_def = max_def } };
        const lo = rnd.uintAtMost(usize, n);
        const hi = lo + rnd.uintAtMost(usize, n - lo);
        var charge: Charge = .{ .cap = std.math.maxInt(usize) };
        const got = try validity(a, col, lo, hi, &charge);
        var nulls: usize = 0;
        for (lo..hi) |row| nulls += @intFromBool(zpq.core.expr.agg.isRowNull(col, row));
        try std.testing.expectEqual(nulls, got.nulls);
        // Every row present: no words, and nothing charged.
        if (nulls == 0) {
            try std.testing.expect(got.words == null and charge.bytes == 0);
            continue;
        }
        try std.testing.expectEqual((hi - lo + 7) / 8, charge.bytes);
        for (lo..hi, 0..) |row, i| {
            const is_null = zpq.core.expr.agg.isRowNull(col, row);
            try std.testing.expectEqual(!is_null, (got.words.?[i / 64] >> @intCast(i % 64)) & 1 != 0);
        }
    }
    var charge: Charge = .{ .cap = 0 };
    const none: @FieldType(Col, "col") = .{ .i64 = .{ .values = &.{ 1, 2, 3 }, .max_def = 1 } };
    const got = try validity(std.testing.allocator, none, 0, 3, &charge);
    try std.testing.expect(got.words == null and got.nulls == 0);
}

test "regression: a refused Arrow validity charge reports ResultTooLarge, not a failed allocation" {
    const n = 65536;
    const levels = try std.testing.allocator.alloc(u32, n);
    defer std.testing.allocator.free(levels);
    const values = try std.testing.allocator.alloc(i64, n);
    defer std.testing.allocator.free(values);
    @memset(values, 1);
    const col: @FieldType(Col, "col") = .{ .i64 = .{ .values = values, .def_levels = levels, .max_def = 1 } };
    // A null in the first, a middle and the last word.
    for ([_]usize{ 0, n / 2 + 5, n - 1 }) |at| {
        @memset(levels, 1);
        levels[at] = 0;
        // Nothing of the result allowance left, and every allocation fails.
        var charge: Charge = .{ .cap = 0 };
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        try std.testing.expectError(error.ResultTooLarge, validity(failing.allocator(), col, 0, n, &charge));
        // A column without nulls neither allocates nor charges.
        @memset(levels, 1);
        const got = try validity(failing.allocator(), col, 0, n, &charge);
        try std.testing.expect(got.words == null and got.nulls == 0);
    }
}
