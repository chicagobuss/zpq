//! Row groups that Bloom filters rule out before anything of them is read. Which filters are worth reading, and how, is
//! for membership.zig, as for every other reader of zpq. This says what is wanted, and reads through a store.
const std = @import("std");
const C = @import("../contract.zig");
const ast = @import("../../core/filter/ast.zig");
const prune = @import("../../core/filter/prune.zig");
const membership = @import("../../core/filter/membership.zig");
const schema = @import("../../core/schema.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const coalescer = @import("../../io/coalescer.zig");
const runTree = @import("../../core/spawn.zig").runTree;
const host = @import("host.zig");
const Footer = @import("footer.zig").Footer;
const A = std.mem.Allocator;

/// For each file whether each of its row groups is ruled out.
pub const RuledOut = struct {
    files: []const []const bool = &.{},
    /// Any filter may have been read.
    asked: bool = false,

    pub fn has(r: RuledOut, file: usize, at: usize) bool {
        return r.files.len > 0 and r.files[file].len > 0 and r.files[file][at];
    }
};

/// How many row groups to look at together. What is known of them goes before the next ones, so it takes the same
/// memory however many there are.
const batch = 1024;
/// With more values than this a filter hardly ever says that all of them are missing, and then none is read.
const most_values = 8 << 10;
/// About what is known of a row group takes: an entry of the footer with its statistics, and a list of the values.
const per_column = 2 << 10;
const per_value = 2 * @sizeOf(membership.Key);

/// Ask the filters of `footers`, one for each file and null for a CSV file. `from.source(n)` reads the files from the
/// `n`th on. What is returned lives in `a`, and all that is taken from `brief` is given back. `room` is what the reader
/// may take in all: with too little of it nothing is asked, and that is settled beforehand.
pub fn ask(
    a: A,
    brief: A,
    footers: []const ?*const Footer,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    room: usize,
    from: anytype,
) !RuledOut {
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    const own = arena.allocator();
    const first = for (footers) |f| {
        if (f) |one| break one;
    } else return .{};

    var asked: std.ArrayList(@FieldType(C.Cut, "column")) = .empty;
    var columns: std.ArrayList(u32) = .empty;
    // Counted before anything is made of them: a list may have more values than there is room for.
    var values: usize = 0;
    for (cuts, 0..) |cut, i| {
        // Keys of a join can be very many, and no file was written for them to be looked up in it.
        if (cut != .column or i < plan.cuts.len and plan.cuts[i] == .keys_of) continue;
        const id: u32 = @intCast(cut.column.id.index());
        const any = for (footers) |f| {
            if (f) |one| if (one.kept.hasBloom(id)) break true;
        } else false;
        if (!any or storedAs(first.meta, cut.column) == null) continue;
        values +|= switch (cut.column.set.keys) {
            .boolean, .wide => continue,
            inline else => |keys| keys.len,
        };
        if (values > most_values) return .{};
        try asked.append(own, cut.column);
        if (std.mem.indexOfScalar(u32, columns.items, id) == null) try columns.append(own, id);
    }
    if (asked.items.len == 0) return .{};
    std.mem.sort(u32, columns.items, {}, std.sort.asc(u32));
    const most = @min(batch, room / 16 / (columns.items.len * per_column + values * per_value));
    if (most == 0) return .{};
    // They are asked of row groups that have these columns alone, one after another.
    var wanted: std.ArrayList(ast.Filter) = .empty;
    for (asked.items) |cut| {
        const at = std.mem.indexOfScalar(u32, columns.items, @intCast(cut.id.index())).?;
        if (try comparisons(own, first.meta, cut, at)) |one| try wanted.append(own, one);
    }
    const filter: ast.Filter = switch (wanted.items.len) {
        0 => return .{},
        1 => wanted.items[0],
        else => .{ .and_filter = .{ .children = wanted.items } },
    };

    const files = try a.alloc([]bool, footers.len);
    @memset(files, &.{});
    var any = false;
    var some: std.heap.ArenaAllocator = .init(brief);
    defer some.deinit();
    var judged: std.heap.ArenaAllocator = .init(brief);
    defer judged.deinit();
    var file: usize = 0;
    var at: usize = 0;
    while (file < footers.len) {
        _ = some.reset(.retain_capacity);
        const s = some.allocator();
        const start = file;
        var metas: std.ArrayList(schema.FileMetaData) = .empty;
        // Each row group's place in its file.
        var places: std.ArrayList([]const usize) = .empty;
        var n: usize = 0;
        while (file < footers.len and n < most) {
            var meta = first.meta.*;
            meta.row_groups = .empty;
            var place: std.ArrayList(usize) = .empty;
            const groups = if (footers[file]) |f| if (hasAny(f, columns.items)) f.kept.groups.len else 0 else 0;
            if (groups > 0) {
                const f = footers[file].?;
                meta = f.meta.*;
                meta.row_groups = .empty;
                while (at < groups and n < most) : (at += 1) {
                    n += 1;
                    // What is the matter with an entry is said by whoever opens the row group.
                    const rg = f.kept.few(s, f.meta, at, columns.items) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => continue,
                    };
                    const has = for (rg.columns.items) |chunk| {
                        if (chunk.meta_data) |cm| if (cm.bloom_filter_offset != null) break true;
                    } else false;
                    if (!has) continue;
                    // Only those that their statistics leave.
                    _ = judged.reset(.retain_capacity);
                    const segment = f.judged(judged.allocator(), at, at, null, cuts) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => continue,
                    };
                    if (segment.judge(cuts) != .some) continue;
                    try meta.row_groups.append(s, rg);
                    try place.append(s, at);
                }
            }
            try metas.append(s, meta);
            try places.append(s, place.items);
            if (at < groups) break;
            file += 1;
            at = 0;
            n += 1;
        }
        const stats = try membership.load(s, brief, filter, metas.items, from.source(start), .{ .dictionaries = false });
        for (metas.items, places.items, start..) |*meta, place, i| for (meta.row_groups.items, place) |*rg, where| {
            if (prune.pruneRowGroup(rg, filter, meta) != .skip) continue;
            if (files[i].len == 0) {
                files[i] = try a.alloc(bool, footers[i].?.kept.groups.len);
                @memset(files[i], false);
            }
            files[i][where] = true;
            any = true;
        };
        // They spared too little to go on reading them.
        if (stats.bloom_stopped) break;
    }
    return .{ .files = if (any) files else &.{}, .asked = true };
}

fn hasAny(f: *const Footer, columns: []const u32) bool {
    return for (columns) |id| {
        if (f.kept.hasBloom(id)) break true;
    } else false;
}

/// What the file stores the column of `cut` as, or null if no filter can answer the cut.
fn storedAs(meta: *const schema.FileMetaData, cut: @FieldType(C.Cut, "column")) ?schema.SchemaElement {
    if (cut.keep_null or cut.seen or cut.set != .keys) return null;
    const leaves = (meta.leaf_index orelse return null).leaves.items;
    const id = cut.id.index();
    if (id >= leaves.len) return null;
    const e = meta.schema.items[leaves[id].element];
    const physical = e.type orelse return null;
    // Their values are compared as something else than what is stored, and so hashed.
    if (decimal.kindFromSchema(&e) != null or schema.isFloat16(e) or physical == .INT96) return null;
    return e;
}

/// `cut` as comparisons of column `at` with what the file stores, or null if it isn't only about some values that it
/// can store.
fn comparisons(a: A, meta: *const schema.FileMetaData, cut: @FieldType(C.Cut, "column"), at: usize) !?ast.Filter {
    const e = storedAs(meta, cut) orelse return null;
    const physical = e.type.?;
    var any: std.ArrayList(ast.Filter) = .empty;
    switch (cut.set.keys) {
        .int => |keys| for (keys) |key| {
            // A key that the type has no place for is in no row, so it is left out.
            if (schema.isUnsignedInt(e)) {
                const v = std.math.cast(u64, key) orelse continue;
                if (physical == .INT32 and v > std.math.maxInt(u32)) continue;
                try any.append(a, .{ .uint64 = .{ .col_idx = at, .op = .Eq, .value = v, .stored = true } });
            } else switch (physical) {
                .INT32 => {
                    const v = std.math.cast(i32, key) orelse continue;
                    try any.append(a, .{ .int32 = .{ .col_idx = at, .op = .Eq, .value = v, .stored = true } });
                },
                .INT64 => try any.append(a, .{ .int64 = .{ .col_idx = at, .op = .Eq, .value = key, .stored = true } }),
                else => return null,
            }
        },
        .double => |keys| for (keys) |key| {
            // Many different bits are a NaN, and equal here.
            if (std.math.isNan(key)) return null;
            switch (physical) {
                .FLOAT => {
                    const near: f32 = @floatCast(key);
                    if (near != key) continue;
                    try any.append(a, .{ .float = .{ .col_idx = at, .op = .Eq, .value = near, .stored = true } });
                },
                .DOUBLE => try any.append(a, .{ .double = .{ .col_idx = at, .op = .Eq, .value = key, .stored = true } }),
                else => return null,
            }
        },
        .bytes => |keys| for (keys) |key| switch (physical) {
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => {
                try any.append(a, .{ .string = .{ .col_idx = at, .op = .Eq, .value = key, .stored = true } });
            },
            else => return null,
        },
        .boolean, .wide => return null,
    }
    return switch (any.items.len) {
        0 => null,
        1 => any.items[0],
        else => .{ .or_filter = .{ .children = any.items } },
    };
}

/// Mapped files.
pub const Local = struct {
    files: []const []const u8,
    rest: membership.MappedSource = undefined,

    pub fn source(l: *Local, start: usize) membership.Source {
        l.rest = .{ .files = l.files[start..] };
        return l.rest.source();
    }
};

/// Files in a store, read by several requests at once.
pub const Remote = struct {
    objects: []const host.Object,
    /// Where the footer of each begins. No filter reaches that far.
    ends: []const usize,
    /// For what a request needs beside its bytes. Several threads take from it.
    brief: A,
    /// How many requests at once, and how many bytes of filters at a time.
    at_once: usize,
    window: usize,
    start: usize = 0,
    /// The file of a request that failed.
    failed: ?usize = null,

    const split = 8 << 20;

    pub fn source(r: *Remote, start: usize) membership.Source {
        r.start = start;
        return .{
            .ctx = r,
            .vtable = &.{ .read = read, .read_into = readInto, .size = size },
            // What today's engine goes by until it has timed a request: 25 ms for one, and 80 MB/s for what it brings.
            .cost = .{
                .request_bytes = 2 << 20,
                .concurrency = r.at_once,
                .max_request = split,
                .gap_cap = coalescer.s3_gap_default,
                .in_flight = r.at_once,
                .split = split,
                .window = r.window,
            },
        };
    }

    fn read(ctx: *anyopaque, a: A, spans: []const membership.Span, out: [][]const u8) anyerror!void {
        const into = try a.alloc([]u8, spans.len);
        for (spans, into, out) |s, *one, *bytes| {
            one.* = try a.alloc(u8, @intCast(s.end - s.start));
            bytes.* = one.*;
        }
        return readInto(ctx, a, spans, into);
    }

    fn size(ctx: *anyopaque, file: u32) u64 {
        const r: *Remote = @ptrCast(@alignCast(ctx));
        return r.ends[r.start + file];
    }

    /// All of every span, or an error.
    fn readInto(ctx: *anyopaque, a: A, spans: []const membership.Span, into: [][]u8) anyerror!void {
        const r: *Remote = @ptrCast(@alignCast(ctx));
        const objects = r.objects[r.start..];
        var next: std.atomic.Value(usize) = .init(0);
        const jobs = try a.alloc(Job, @max(1, @min(spans.len, r.at_once)));
        for (jobs) |*job| job.* = .{ .objects = objects, .brief = r.brief, .spans = spans, .into = into, .next = &next };
        if (jobs.len == 1 or !runTree(Job, jobs, .{}, Job.run)) jobs[0].run();
        // Of several that fail, always the same one is reported.
        var failed: ?Job.Failed = null;
        for (jobs) |job| if (job.failed) |one| {
            if (failed == null or one.at < failed.?.at) failed = one;
        };
        const one = failed orelse return;
        r.failed = r.start + spans[one.at].file;
        return one.err;
    }

    const Job = struct {
        objects: []const host.Object,
        brief: A,
        spans: []const membership.Span,
        into: [][]u8,
        next: *std.atomic.Value(usize),
        failed: ?Failed = null,

        const Failed = struct { at: usize, err: anyerror };

        fn run(job: *Job) void {
            var arena: std.heap.ArenaAllocator = .init(job.brief);
            defer arena.deinit();
            while (true) {
                _ = arena.reset(.free_all);
                const i = job.next.fetchAdd(1, .monotonic);
                if (i >= job.spans.len) return;
                const s = job.spans[i];
                _ = job.objects[s.file].fetch(arena.allocator(), @intCast(s.start), job.into[i]) catch |err| {
                    job.failed = .{ .at = i, .err = err };
                    return;
                };
            }
        }
    };
};

const t = std.testing;

test "spine read: a wanted value is asked for as the file stores it, or the filters aren't asked" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const nan = std.math.nan(f64);
    const unsigned: schema.LogicalType = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    const money: schema.LogicalType = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } };
    const Case = struct {
        type: schema.Type,
        logical: ?schema.LogicalType = null,
        keys: C.Plain,
        /// How many values are asked for. Null if none is.
        asked: ?usize,
    };
    for ([_]Case{
        .{ .type = .INT32, .keys = .{ .int = &.{ -5, 7 } }, .asked = 2 },
        .{ .type = .INT32, .keys = .{ .int = &.{ 7, 1 << 40 } }, .asked = 1 },
        .{ .type = .INT32, .keys = .{ .int = &.{1 << 40} }, .asked = null },
        .{ .type = .INT32, .logical = unsigned, .keys = .{ .int = &.{ -1, 5, 4_000_000_000, 1 << 32 } }, .asked = 2 },
        .{ .type = .INT64, .keys = .{ .int = &.{1 << 40} }, .asked = 1 },
        .{ .type = .INT64, .keys = .{ .double = &.{1} }, .asked = null },
        .{ .type = .INT96, .keys = .{ .int = &.{1} }, .asked = null },
        .{ .type = .INT32, .logical = money, .keys = .{ .int = &.{100} }, .asked = null },
        .{ .type = .FLOAT, .keys = .{ .double = &.{ 0.1, 0.5 } }, .asked = 1 },
        .{ .type = .DOUBLE, .keys = .{ .double = &.{ -0.0, 0.1 } }, .asked = 2 },
        .{ .type = .DOUBLE, .keys = .{ .double = &.{ 0.1, nan } }, .asked = null },
        .{ .type = .BYTE_ARRAY, .keys = .{ .bytes = &.{ "", "a" } }, .asked = 2 },
        .{ .type = .BOOLEAN, .keys = .{ .boolean = &.{true} }, .asked = null },
    }) |case| {
        errdefer std.debug.print("{t}, {any}\n", .{ case.type, case.keys });
        const none: schema.SchemaElement = .{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = 1,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        var elements = [_]schema.SchemaElement{ none, none };
        elements[1].name = "c";
        elements[1].type = case.type;
        elements[1].logical_type = case.logical;
        elements[1].num_children = null;
        elements[1].repetition_type = .OPTIONAL;
        var meta: schema.FileMetaData = .{
            .version = 0,
            .schema = .fromOwnedSlice(&elements),
            .num_rows = 0,
            .created_by = null,
            .row_groups = .empty,
        };
        try meta.indexLeaves(a);
        const got = try comparisons(a, &meta, .{ .id = .of(0), .set = .{ .keys = case.keys }, .keep_null = false }, 0);
        const n: ?usize = if (got) |f| (if (f == .or_filter) f.or_filter.children.len else 1) else null;
        try t.expectEqual(case.asked, n);
        // With a NULL among what is wanted, or after the values themselves were seen, a filter proves nothing.
        for ([_][2]bool{ .{ true, false }, .{ false, true } }) |no| {
            const set: @FieldType(@FieldType(C.Cut, "column"), "set") = .{ .keys = case.keys };
            const cut: @FieldType(C.Cut, "column") = .{ .id = .of(0), .set = set, .keep_null = no[0], .seen = no[1] };
            try t.expectEqual(null, try comparisons(a, &meta, cut, 0));
        }
    }
}
