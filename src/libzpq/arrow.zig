//! Arrow C Data/Stream ABI. Only independent C-heap storage crosses this boundary.
const std = @import("std");
const zpq = @import("zpq");
const Batch = zpq.engine.arrow.Batch;
const budgets = @import("budget.zig");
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

pub fn makeSchema(cols: zpq.engine.contract.Schema) !Schema {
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
        child.format = (try zpq.engine.arrow.format(co.arena.allocator(), col.meaning)).ptr;
        child.name = (try dupeZ(co.arena.allocator(), col.name)).ptr;
        if (zpq.engine.arrow.childFormat(col.meaning)) |cfmt| {
            const ca = co.arena.allocator();
            const list = try ca.alloc(*Schema, 1);
            const item = try ca.create(Schema);
            const io = try Storage.create();
            item.* = .{
                .format = cfmt.ptr, .name = "item", .flags = 2, .release = releaseSchema, .private_data = io,
            };
            list[0] = item;
            child.children = list.ptr;
            child.n_children = 1;
        }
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

pub const Charge = struct {
    bytes: usize = 0,
    /// Set by the service once it has read the request.
    cap: usize = 0,
    fn add(self: *Charge, n: usize) !void {
        if (n > self.cap -| self.bytes) return error.ResultTooLarge;
        self.bytes += n;
    }
};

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

fn fillBuffers(a: std.mem.Allocator, charge: *Charge, dst: []?*const anyopaque, bufs: []const []const u8) !void {
    for (dst, bufs, 0..) |*to, from, i| {
        // Without its first buffer a column has a value in every row. The others are there even if they are empty.
        if (i == 0 and from.len == 0) {
            to.* = null;
            continue;
        }
        try charge.add(from.len);
        const bytes = try a.alignedAlloc(u8, .fromByteUnits(Batch.alignment), from.len);
        @memcpy(bytes, from);
        to.* = bytes.ptr;
    }
}

/// A batch with storage of its own: the one that comes is only lent.
pub fn copyOf(batch: Batch, charge: *Charge) !Array {
    var out = try structOf(batch.rows, batch.columns.len);
    errdefer releaseArray(&out);
    for (batch.columns) |part| {
        const child, const a = try addColumn(&out);
        const buffers = try a.alloc(?*const anyopaque, part.count);
        try fillBuffers(a, charge, buffers, part.buffers[0..part.count]);
        child.null_count = @intCast(part.nulls);
        child.n_buffers = @intCast(part.count);
        child.buffers = buffers.ptr;
        if (part.child) |ch| {
            child.children = (try a.alloc(*Array, 1)).ptr;
            const item, const ia = try addColumn(child);
            item.length = @intCast(ch.length);
            item.null_count = @intCast(ch.nulls);
            const cbufs = try ia.alloc(?*const anyopaque, ch.count);
            try fillBuffers(ia, charge, cbufs, ch.buffers[0..ch.count]);
            item.n_buffers = @intCast(ch.count);
            item.buffers = cbufs.ptr;
        }
    }
    return out;
}

/// One bounded producer slot. Exported batches own their storage, so retaining one never stalls the next pull.
///
/// The host may hold a stream for longer than its context. So `context` and `budget` are there only until `done`, and
/// the context waits for the producer until then.
pub const State = struct {
    context: *anyopaque,
    budget: *budgets.Budget,
    claim: budgets.Claim = .{ .stream = true },
    /// Its place among the context's streams.
    node: std.DoublyLinkedList.Node = .{},
    body: []u8,
    thread: ?std.Thread = null,
    lock: c.pthread_mutex_t = .{},
    cond: c.pthread_cond_t = .{},
    schema: ?Schema = null,
    pending: ?Array = null,
    done: bool = false,
    cancelled: bool = false,
    /// The context was closed before the stream was done: it ends with an error, whatever became of the query.
    closed: bool = false,
    failure: ?[:0]u8 = null,
    code: c_int = 0,
    charge: Charge = .{},

    pub const closed_text = "{\"error\":\"closed\",\"reason\":\"Closed\"," ++
        "\"message\":\"the context was closed before the stream's end\"}";

    pub fn batches(self: *State) zpq.engine.arrow.Out {
        return .{ .ctx = self, .schema = fieldsFn, .batch = lentFn };
    }
    pub fn stream(self: *State) Stream {
        return .{ .get_schema = getSchema, .get_next = getNext, .get_last_error = lastError, .release = release, .private_data = self };
    }
    fn fieldsFn(ptr: *anyopaque, fields: zpq.engine.contract.Schema) !void {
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
    fn lentFn(ptr: *anyopaque, batch: Batch) !void {
        const self: *State = @ptrCast(@alignCast(ptr));
        try self.awaitRoom();
        try self.offer(try copyOf(batch, &self.charge));
    }
    /// Until the reader has taken the batch before: only then is the next one made.
    fn awaitRoom(self: *State) !void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (self.pending != null and !self.cancelled) {
            self.budget.park(&self.claim, true);
            defer self.budget.park(&self.claim, false);
            while (self.pending != null and !self.cancelled) _ = c.pthread_cond_wait(&self.cond, &self.lock);
        }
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
    /// The producer's last word. It doesn't touch the context's budget after this.
    pub fn finish(self: *State, message: ?[]const u8, oom: bool) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (if (self.closed) closed_text else message) |m| {
            self.failure = dupeZ(gpa, m) catch null;
            self.code = if (oom) @backingInt(c.E.NOMEM) else @backingInt(c.E.IO);
        }
        self.done = true;
        _ = c.pthread_cond_broadcast(&self.cond);
    }
    /// Ends the stream because its context goes. What has not been handed out is dropped, and reading on is an error, so
    /// that nobody takes a part of an answer for all of it. The reader keeps the stream, and releases it when it likes.
    pub fn close(self: *State) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (self.done) return;
        self.closed = true;
        self.cancelled = true;
        if (self.pending) |*array| releaseArray(array);
        self.pending = null;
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
        const self = get(s);
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        return if (self.failure) |v| v.ptr else null;
    }
    fn release(s: *Stream) callconv(.c) void {
        const self = get(s);
        _ = c.pthread_mutex_lock(&self.lock);
        self.cancelled = true;
        // It may still wait for its memory.
        if (!self.done) self.budget.cancel(&self.claim);
        _ = c.pthread_cond_broadcast(&self.cond);
        _ = c.pthread_mutex_unlock(&self.lock);
        if (self.thread) |t| t.join();
        self.destroy();
        s.release = null;
        s.private_data = null;
    }
    /// Once there's no producer, or not yet.
    pub fn destroy(self: *State) void {
        if (self.schema) |*schema| releaseSchema(schema);
        if (self.pending) |*array| releaseArray(array);
        if (self.failure) |v| gpa.free(v);
        gpa.free(self.body);
        _ = c.pthread_cond_destroy(&self.cond);
        _ = c.pthread_mutex_destroy(&self.lock);
        gpa.destroy(self);
    }
};

test "copyOf charges the validity bitmap against the result cap" {
    const values = std.mem.asBytes(&[_]i64{ 1, 2, 3, 4, 5, 6, 7, 8 });
    const validity = [_]u8{0b1111_1110};
    const non_null: Batch = .{
        .rows = 8,
        .columns = &.{.{ .nulls = 0, .buffers = .{ &.{}, values, &.{} }, .count = 2 }},
    };
    const nullable: Batch = .{
        .rows = 8,
        .columns = &.{.{ .nulls = 1, .buffers = .{ &validity, values, &.{} }, .count = 2 }},
    };

    // A cap equal to the values fits a non-null column, but refuses a nullable one once the validity bitmap is charged.
    var fits: Charge = .{ .cap = values.len };
    var ok = try copyOf(non_null, &fits);
    defer ok.release.?(&ok);
    try std.testing.expectEqual(values.len, fits.bytes);
    try std.testing.expect(ok.children.?[0].buffers.?[0] == null);

    var too_small: Charge = .{ .cap = values.len };
    try std.testing.expectError(error.ResultTooLarge, copyOf(nullable, &too_small));

    // Refusing the validity bitmap itself (first buffer) also returns ResultTooLarge cleanly.
    var no_room: Charge = .{ .cap = 0 };
    try std.testing.expectError(error.ResultTooLarge, copyOf(nullable, &no_room));

    // Raising the cap by the validity bitmap length admits the nullable array.
    var exact: Charge = .{ .cap = values.len + validity.len };
    var copied = try copyOf(nullable, &exact);
    defer copied.release.?(&copied);
    try std.testing.expectEqual(values.len + validity.len, exact.bytes);
    try std.testing.expectEqual(@as(i64, 1), copied.children.?[0].null_count);
    try std.testing.expect(copied.children.?[0].buffers.?[0] != null);
}

test "makeSchema, cloneSchema, and copyOf handle numeric list child arrays and charge child buffers" {
    const t = std.testing;
    const cols = [_]zpq.engine.contract.Field{
        .{ .name = "v", .meaning = .{ .float_list = .f32 }, .nullable = true },
    };
    var sc = try makeSchema(&cols);
    defer sc.release.?(&sc);
    var cloned = try cloneSchema(sc);
    defer cloned.release.?(&cloned);
    try t.expectEqualStrings("+l", std.mem.span(cloned.children.?[0].format.?));
    try t.expectEqual(@as(i64, 1), cloned.children.?[0].n_children);
    try t.expectEqualStrings("f", std.mem.span(cloned.children.?[0].children.?[0].format.?));
    try t.expectEqualStrings("item", std.mem.span(cloned.children.?[0].children.?[0].name.?));

    const offs = std.mem.asBytes(&[_]i32{ 0, 2, 2 });
    const c_valid = [_]u8{0b10};
    const vals = std.mem.asBytes(&[_]f32{ 0.0, -1.5 });
    const batch: Batch = .{
        .rows = 2,
        .columns = &.{.{
            .nulls = 1,
            .buffers = .{ &.{0b01}, offs, "" },
            .count = 2,
            .child = .{ .length = 2, .nulls = 1, .buffers = .{ &c_valid, vals, "" }, .count = 2 },
        }},
    };
    // Cap covering parent buffers but not child buffers must fail cleanly without leaking.
    var small: Charge = .{ .cap = 1 + offs.len };
    try t.expectError(error.ResultTooLarge, copyOf(batch, &small));

    var exact: Charge = .{ .cap = 1 + offs.len + c_valid.len + vals.len };
    var out = try copyOf(batch, &exact);
    defer out.release.?(&out);
    try t.expectEqual(exact.cap, exact.bytes);
    const list = out.children.?[0];
    try t.expectEqual(@as(i64, 1), list.n_children);
    const item = list.children.?[0];
    try t.expectEqual(@as(i64, 2), item.length);
    try t.expectEqual(@as(i64, 1), item.null_count);
    try t.expect(item.buffers.?[0] != null and item.buffers.?[1] != null);
}
