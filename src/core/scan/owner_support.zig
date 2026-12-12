const std = @import("std");
const testing = std.testing;
const schema = @import("../schema.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const agg_dense = @import("../expr/agg_dense.zig");
const key_pack = @import("../expr/key_pack.zig");
const ndv = @import("../ndv.zig");
const scan_types = @import("types.zig");
const BoundOutputColumn = scan_types.BoundOutputColumn;
const WorkItem = scan_types.WorkItem;
const leafSchemaElem = @import("binding.zig").leafSchemaElem;

pub const IntegerRangeHint = struct {
    known: bool = true,
    lo: i64 = std.math.maxInt(i64),
    hi: i64 = std.math.minInt(i64),

    pub fn include(self: *@This(), rg: *const schema.RowGroup, meta: *const schema.FileMetaData, ci: usize) void {
        if (rg.num_rows <= 0) return;
        const bounds = @import("../parquet/statistics.zig").chunkStats(rg, ci, meta, .corroborated).bounds;
        if (bounds) |b| {
            if (b.min.len == 8 and b.max.len == 8) {
                self.lo = @min(self.lo, std.mem.readInt(i64, b.min[0..8], .little));
                self.hi = @max(self.hi, std.mem.readInt(i64, b.max[0..8], .little));
                return;
            }
        }
        self.known = false;
    }

    pub fn small(self: @This(), rows: usize) bool {
        if (!self.known or self.lo > self.hi) return false;
        const span: u128 = @intCast(@as(i128, self.hi) - self.lo + 1);
        return span < rows / 4;
    }
};

pub const IntBounds = struct { lo: i128, hi: i128 };

fn readStatInt(bytes: []const u8, ref: expr_ast.ColRef) i128 {
    return if (ref.physical_type == .INT32)
        if (ref.unsigned_32) std.mem.readInt(u32, bytes[0..4], .little) else std.mem.readInt(i32, bytes[0..4], .little)
    else if (ref.unsigned_64) std.mem.readInt(u64, bytes[0..8], .little) else std.mem.readInt(i64, bytes[0..8], .little);
}

pub fn footerIntBounds(metas: []const schema.FileMetaData, work: ?[]const WorkItem, ref: expr_ast.ColRef) ?IntBounds {
    const width: usize = switch (ref.physical_type) {
        .INT32 => 4,
        .INT64 => 8,
        else => return null,
    };
    var lo: i128 = std.math.maxInt(i128);
    var hi: i128 = std.math.minInt(i128);
    for (0..if (work) |w| w.len else metas.len) |i| {
        const meta = &metas[if (work) |w| w[i].file else i];
        const rgs = if (work) |w| meta.row_groups.items[w[i].rg .. w[i].rg + 1] else meta.row_groups.items;
        for (rgs) |*rg| {
            if (rg.num_rows <= 0) continue;
            const b = @import("../parquet/statistics.zig").chunkStats(rg, ref.col_idx, meta, .corroborated).bounds orelse return null;
            if (b.min.len != width or b.max.len != width) return null;
            lo = @min(lo, readStatInt(b.min, ref));
            hi = @max(hi, readStatInt(b.max, ref));
        }
    }
    return if (lo <= hi) .{ .lo = lo, .hi = hi } else null;
}

fn rawIntegerField(metas: []const schema.FileMetaData, key: expr_ast.ColRef, scan_all: bool) key_pack.RawField {
    var field: key_pack.RawField = .{
        .bits = if (key.physical_type == .INT32) 32 else 64,
        .signed = !key.unsigned_32 and !key.unsigned_64,
    };
    if (scan_all) return field;
    const b = footerIntBounds(metas, null, key) orelse return field;
    var bits: u7 = 1;
    while (bits < field.bits) : (bits += 1) {
        const candidate: key_pack.RawField = .{ .bits = bits, .signed = field.signed };
        _ = candidate.encode(b.lo) catch continue;
        _ = candidate.encode(b.hi) catch continue;
        field.bits = bits;
        break;
    }
    return field;
}

pub fn pairRawIdentity(gpa: std.mem.Allocator, arena: std.mem.Allocator, metas: []const schema.FileMetaData, axes: []const expr_ast.Expr, scan_all: bool) !?key_pack.Plan {
    const fields = try arena.alloc(key_pack.RawField, axes.len);
    for (axes, fields) |axis, *field| {
        if (axis != .col_ref) return null;
        const key = axis.col_ref;
        if (key.physical_type != .INT32 and key.physical_type != .INT64) return null;
        field.* = rawIntegerField(metas, key, scan_all);
    }
    return key_pack.Plan.initFields(gpa, axes, null, fields);
}

const placeholder_axis: agg_dense.Axis = .{ .values = .{ .int64 = &.{} }, .trans = &.{}, .file_base = &.{}, .bytes = 0 };

/// Retained GROUP BY key fields and (when any key is coded) shared dictionary axes reused across passes.
pub const PairKeyBasis = struct {
    fields: []key_pack.RawField,
    coded: u64 = 0,
    domain: ?agg_dense.Domain = null,
    pub fn deinit(b: *PairKeyBasis, gpa: std.mem.Allocator) void {
        if (b.domain) |*d| d.deinit(gpa);
        b.domain = null;
    }
    pub fn retainedBytes(b: *const PairKeyBasis) usize {
        return if (b.domain) |d| d.bytes else 0;
    }
};

pub fn initPairKeyBasis(gpa: std.mem.Allocator, arena: std.mem.Allocator, metas: []const schema.FileMetaData, axes: []const expr_ast.Expr, scan_all: bool, files: []const ndv.File, workers: usize, max_memory: usize, identity_limit: usize, allow_coded: bool) !?PairKeyBasis {
    if (axes.len == 0 or axes.len > 64) return null;
    const fields = try arena.alloc(key_pack.RawField, axes.len);
    var coded: u64 = 0;
    var n_coded: usize = 0;
    for (axes, fields, 0..) |axis, *field, i| {
        if (axis != .col_ref) return null;
        const key = axis.col_ref;
        if (key.expr_type == .str and (key.physical_type == .BYTE_ARRAY or key.physical_type == .FIXED_LEN_BYTE_ARRAY)) {
            if (!allow_coded) return null;
            coded |= @as(u64, 1) << @intCast(i);
            n_coded += 1;
            field.* = .{ .bits = 1, .signed = false };
            continue;
        }
        if (key.expr_type != .i64 or (key.physical_type != .INT32 and key.physical_type != .INT64)) return null;
        field.* = rawIntegerField(metas, key, scan_all);
    }
    if (coded == 0) return .{ .fields = fields };
    var min_bits: usize = 0;
    for (fields) |f| min_bits +|= @as(usize, f.bits) + 1;
    if (min_bits > key_pack.max_bits) return null;
    const strs = try arena.alloc(expr_ast.Expr, n_coded);
    var si: usize = 0;
    for (axes, 0..) |axis, i| if (((coded >> @intCast(i)) & 1) != 0) {
        strs[si] = axis;
        si += 1;
    };
    var kept = (try ndv.retainIdentity(gpa, arena, files, metas, strs, workers, max_memory, identity_limit)) orelse return null;
    const full = gpa.alloc(agg_dense.Axis, axes.len) catch |err| {
        kept.deinit(gpa);
        return err;
    };
    si = 0;
    for (full, fields, 0..) |*slot, *field, i| {
        if (((coded >> @intCast(i)) & 1) != 0) {
            slot.* = kept.axes[si];
            si += 1;
            const n = slot.len();
            field.* = .{ .bits = if (n <= 1) 1 else @intCast(std.math.log2_int_ceil(usize, n)), .signed = false };
        } else slot.* = placeholder_axis;
    }
    gpa.free(kept.axes);
    return .{ .fields = fields, .coded = coded, .domain = .{ .axes = full, .bytes = kept.bytes +| (axes.len - n_coded) *| @sizeOf(agg_dense.Axis) } };
}

pub fn pairMixedIdentity(gpa: std.mem.Allocator, arena: std.mem.Allocator, metas: []const schema.FileMetaData, axes: []const expr_ast.Expr, scan_all: bool, files: []const ndv.File, workers: usize, max_memory: usize, identity_limit: usize, allow_coded: bool, domain: *?agg_dense.Domain) !?key_pack.Plan {
    const basis = (try initPairKeyBasis(gpa, arena, metas, axes, scan_all, files, workers, max_memory, identity_limit, allow_coded)) orelse return null;
    if (basis.coded == 0) return key_pack.Plan.initFields(gpa, axes, null, basis.fields);
    domain.* = basis.domain;
    return key_pack.Plan.initMixed(gpa, axes, &domain.*.?, basis.fields, basis.coded);
}

/// Build one pass's `(keys..., arg)` identity reusing `basis`'s key fields and coded string key IDs.
/// `arg_axis` takes sole ownership of any retained string argument axis; `pass_domain` borrows `arena` memory.
pub fn initPairPassIdentity(gpa: std.mem.Allocator, arena: std.mem.Allocator, metas: []const schema.FileMetaData, keys: []const expr_ast.Expr, basis: *const PairKeyBasis, arg: expr_ast.Expr, scan_all: bool, files: []const ndv.File, workers: usize, max_memory: usize, identity_limit: usize, allow_coded: bool, arg_axis: *?agg_dense.Axis, pass_domain: *?agg_dense.Domain) !?key_pack.Plan {
    if (keys.len == 0 or keys.len >= 64 or basis.fields.len != keys.len or arg != .col_ref) return null;
    const axes = try arena.alloc(expr_ast.Expr, keys.len + 1);
    @memcpy(axes[0..keys.len], keys);
    axes[keys.len] = arg;
    const fields = try arena.alloc(key_pack.RawField, keys.len + 1);
    @memcpy(fields[0..keys.len], basis.fields);
    var coded = basis.coded;
    const ref = arg.col_ref;
    if (ref.expr_type == .str and (ref.physical_type == .BYTE_ARRAY or ref.physical_type == .FIXED_LEN_BYTE_ARRAY)) {
        if (!allow_coded) return null;
        var min_bits: usize = 2;
        for (basis.fields) |f| min_bits +|= @as(usize, f.bits) + 1;
        if (min_bits > key_pack.max_bits) return null;
        const kept = (try ndv.retainIdentity(gpa, arena, files, metas, &.{arg}, workers, max_memory, identity_limit)) orelse return null;
        arg_axis.* = kept.axes[0];
        gpa.free(kept.axes);
        coded |= @as(u64, 1) << @intCast(keys.len);
        const n = arg_axis.*.?.len();
        fields[keys.len] = .{ .bits = if (n <= 1) 1 else @intCast(std.math.log2_int_ceil(usize, n)), .signed = false };
    } else if (ref.expr_type == .i64 and (ref.physical_type == .INT32 or ref.physical_type == .INT64)) {
        fields[keys.len] = rawIntegerField(metas, ref, scan_all);
    } else return null;
    if (coded == 0) return key_pack.Plan.initFields(gpa, axes, null, fields);
    const dom_axes = try arena.alloc(agg_dense.Axis, keys.len + 1);
    if (basis.domain) |d| @memcpy(dom_axes[0..keys.len], d.axes) else @memset(dom_axes[0..keys.len], placeholder_axis);
    dom_axes[keys.len] = arg_axis.* orelse placeholder_axis;
    pass_domain.* = .{ .axes = dom_axes, .bytes = basis.retainedBytes() +| (if (arg_axis.*) |ax| ax.bytes else 0) };
    return key_pack.Plan.initMixed(gpa, axes, &pass_domain.*.?, fields, coded);
}

pub fn outputNamesBytes(outputs: []const BoundOutputColumn) usize {
    var bytes = outputs.len *| @sizeOf([]const u8);
    for (outputs) |out| bytes +|= out.name.len;
    return bytes;
}

/// Equal-width raw numeric identities avoid a dictionary-wide comparison on every sliced callback. Retain coded
/// identities where they make the physical record narrower, or where strings have no raw numeric image.
pub fn ownerIdentity(
    gpa: std.mem.Allocator,
    keys: []const expr_ast.Expr,
    domain: ?*const agg_dense.Domain,
) !?key_pack.Plan {
    var best = try key_pack.Plan.init(gpa, keys, null);
    errdefer if (best) |*p| p.deinit(gpa);
    if (domain) |d| if (best == null or !best.?.fitsBits(u64)) {
        var coded = (try key_pack.Plan.init(gpa, keys, d)) orelse return best;
        if (best == null or coded.fitsBits(u64)) {
            if (best) |*p| p.deinit(gpa);
            return coded;
        }
        coded.deinit(gpa);
    };
    return best;
}

/// min/max of a bare column returns one of that column's values, so its output can carry the column's type.
pub fn passThroughSource(call: expr_agg.AggCall, meta: *const schema.FileMetaData) ?schema.SchemaElement {
    if (call.func != .min and call.func != .max and call.func != .arg_max and call.func != .arg_min) return null;
    const arg = call.arg orelse return null;
    if (arg != .col_ref) return computedAnswer(arg);
    if (call.as_date) return date_answer;
    return leafSchemaElem(meta, arg.col_ref.col_idx);
}

/// The type a computed answer column (a key, min or max of an expression) passes through as, where its i64 lane alone
/// would print and write a number: a BOOLEAN, a DATE, or a TIMESTAMP in its unit and time zone. Null for anything else.
pub fn computedAnswer(e: expr_ast.Expr) ?schema.SchemaElement {
    if (e.isBoolean()) return boolean_answer;
    if (e.isInt96()) {
        var elem = date_answer;
        elem.type = .INT96;
        elem.logical_type = null;
        elem.converted_type = null;
        return elem;
    }
    return e.temporalElement();
}

/// The type `min`/`max` of `make_date(col)` answers as (`AggCall.as_date`), whatever integer type `col` has, and a
/// computed DATE answer column (a key, min or max of `make_date(x)`): printed as its days, written and exported DATE.
pub const date_answer: schema.SchemaElement = .{
    .type = .INT32,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "",
    .num_children = null,
    .scale = null,
    .precision = null,
    .field_id = null,
    .converted_type = .DATE,
    .logical_type = .{ .DATE = .{} },
};

/// The type a computed BOOLEAN answer column (a key, min or max of a BOOLEAN expression) passes through as, as a bare
/// BOOLEAN column's does: printed true/false and written BOOLEAN, though its lane holds 0/1.
pub const boolean_answer: schema.SchemaElement = .{
    .type = .BOOLEAN,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "",
    .num_children = null,
    .scale = null,
    .precision = null,
    .field_id = null,
};

test "sparse owner identity prefers raw numeric words but retains narrower coded or string keys" {
    const Trial = struct {
        fn run(a: std.mem.Allocator) !void {
            var values = [_]u64{9};
            var trans = [_]u32{ 0, 1 };
            var translations = [_][]u32{&trans};
            var files = [_]usize{0};
            var axes = [_]agg_dense.Axis{.{
                .values = .{ .int32 = &values },
                .trans = &translations,
                .file_base = &files,
                .bytes = 0,
            }};
            const domain: agg_dense.Domain = .{ .axes = &axes, .bytes = 0 };
            const key: expr_ast.Expr = .{ .col_ref = .{
                .col_idx = 0,
                .physical_type = .INT32,
                .expr_type = .i64,
            } };
            var raw = (try ownerIdentity(a, &.{key}, &domain)).?;
            defer raw.deinit(a);
            try testing.expect(raw.encoding.source == .raw and raw.domain == null and raw.fitsBits(u64));
            const wide: expr_ast.Expr = .{ .col_ref = .{
                .col_idx = 0,
                .physical_type = .INT64,
                .expr_type = .i64,
                .unsigned_64 = true,
            } };
            axes[0].values = .{ .int64 = &values };
            var coded = (try ownerIdentity(a, &.{wide}, &domain)).?;
            defer coded.deinit(a);
            try testing.expect(coded.encoding.source == .dictionary and coded.fitsBits(u64));
            var chars = [_]u8{'x'};
            var strings = [_][]u8{&chars};
            axes[0].values = .{ .bytes = &strings };
            const string: expr_ast.Expr = .{ .col_ref = .{
                .col_idx = 0,
                .physical_type = .BYTE_ARRAY,
                .expr_type = .str,
            } };
            var text = (try ownerIdentity(a, &.{string}, &domain)).?;
            defer text.deinit(a);
            try testing.expect(text.encoding.source == .dictionary);
        }
    };
    try Trial.run(testing.allocator);
    try testing.checkAllAllocationFailures(testing.allocator, Trial.run, .{});
}

test "DISTINCT PairKeyBasis shares coded string key IDs identically across multi-DISTINCT passes" {
    const metadata = @import("../parquet/metadata.zig");
    const consumer = @import("../consumer.zig");
    var setup_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const n = 256;
    const k = try sa.alloc(i64, n);
    const ks = try sa.alloc([]const u8, n);
    const x = try sa.alloc(i64, n);
    const str_arg = try sa.alloc([]const u8, n);
    var key_vals: [11][]const u8 = undefined;
    for (&key_vals, 0..) |*v, i| v.* = try std.fmt.allocPrint(sa, "k{d:0>2}", .{i});
    var arg_vals: [7][]const u8 = undefined;
    for (&arg_vals, 0..) |*v, i| v.* = try std.fmt.allocPrint(sa, "a{d:0>2}", .{i});
    for (0..n) |i| {
        k[i] = @intCast(i % 19);
        ks[i] = key_vals[i % key_vals.len];
        x[i] = @intCast(i % 31);
        str_arg[i] = arg_vals[i % arg_vals.len];
    }
    var sink: @import("../writer/streaming.zig").MemorySink = .{ .arena = sa };
    var file = try consumer.AggregateFile.init(sa, sink.sink());
    defer file.deinit();
    var cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
        .{ .name = "ks", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = ks } } },
        .{ .name = "x", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = x } } },
        .{ .name = "sa", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = str_arg } } },
    };
    try file.append(&cols, n, .SNAPPY, .{}, .{});
    _ = try file.finish(&cols);
    const bytes = try sa.dupe(u8, sink.buffer.items);
    const meta = try metadata.open(sa, bytes);
    const metas = [_]schema.FileMetaData{meta};
    const files = [_]ndv.File{.{ .bytes = bytes, .local = true }};
    const keys = [_]expr_ast.Expr{
        .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } },
        .{ .col_ref = .{ .col_idx = 1, .physical_type = .BYTE_ARRAY, .expr_type = .str } },
    };
    const arg0: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64 } };
    const arg1: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .BYTE_ARRAY, .expr_type = .str } };

    const Trial = struct {
        fn run(a: std.mem.Allocator, ms: []const schema.FileMetaData, fs: []const ndv.File, ks_in: []const expr_ast.Expr, a0: expr_ast.Expr, a1: expr_ast.Expr) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const aa = arena.allocator();
            var basis = (try initPairKeyBasis(a, aa, ms, ks_in, false, fs, 1, 64 << 20, 1024, true)) orelse return error.OutOfMemory;
            defer basis.deinit(a);
            var ax0: ?agg_dense.Axis = null;
            defer if (ax0) |*ax| ax.deinit(a);
            var ax1: ?agg_dense.Axis = null;
            defer if (ax1) |*ax| ax.deinit(a);
            var d0: ?agg_dense.Domain = null;
            var d1: ?agg_dense.Domain = null;
            var p0 = (try initPairPassIdentity(a, aa, ms, ks_in, &basis, a0, false, fs, 1, 64 << 20, 1024, true, &ax0, &d0)) orelse return error.OutOfMemory;
            defer p0.deinit(a);
            var p1 = (try initPairPassIdentity(a, aa, ms, ks_in, &basis, a1, false, fs, 1, 64 << 20, 1024, true, &ax1, &d1)) orelse return error.OutOfMemory;
            defer p1.deinit(a);
            try testing.expectEqual(@as(u64, 0b010), p0.coded);
            try testing.expectEqual(@as(u64, 0b110), p1.coded);
            try testing.expectEqual(p0.domain.?.axes[1].values.bytes.ptr, p1.domain.?.axes[1].values.bytes.ptr);
            try testing.expectEqualSlices(key_pack.RawField, p0.fields[0..2], p1.fields[0..2]);
        }
    };
    try Trial.run(testing.allocator, &metas, &files, &keys, arg0, arg1);
    try testing.checkAllAllocationFailures(testing.allocator, Trial.run, .{ &metas, &files, &keys, arg0, arg1 });
}
