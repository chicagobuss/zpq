const std = @import("std");
const testing = std.testing;
const metadata = @import("../parquet/metadata.zig");
const schema = @import("../schema.zig");
const meaning = @import("../meaning.zig");
const expr_ast = @import("../expr/ast.zig");
const core_memory = @import("../memory.zig");
const Diag = @import("../diag.zig").Diag;
const scan_types = @import("types.zig");
const scan_footers = @import("footers.zig");
const scan_result = @import("result.zig");
const plan_types = @import("plan_types.zig");
const execute = @import("execute.zig");

const MultiAggArgs = scan_types.MultiAggArgs;
const BoundAggregate = scan_types.BoundAggregate;
const Input = scan_types.Input;

pub fn loadFixture(path: []const u8) !?[]u8 {
    return metadata.readFileSlice(path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{path});
            return null;
        }
        return err;
    };
}

pub const full_match_fixture = "ci/fixtures/parquet/full_match.parquet";

pub fn loadFullMatchFixture() !?[]u8 {
    return metadata.readFileSlice(full_match_fixture, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{full_match_fixture});
            return null;
        }
        return err;
    };
}

pub const FlagOpts = struct {
    aggregate: []const u8 = "",
    group_by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    select_cols: ?[]const expr_ast.SelectColumn = null,
    result_order: expr_ast.ResultOrder = .{},
    trust_stats: bool = false,
    ledger: ?*core_memory.SharedBudget = null,
    tree_plans: bool = false,
    diag: ?*Diag = null,
};

pub const TestMultiAggSpec = blk: {
    const base = @typeInfo(MultiAggArgs).@"struct";
    const extra = @typeInfo(struct {
        aggregate: []const u8 = "",
        group_by: ?[]const u8 = null,
        filter: ?[]const u8 = null,
        column_order: ?[]const u8 = null,
    }).@"struct";
    const n = base.field_names.len + extra.field_names.len;
    var names: [n][]const u8 = undefined;
    var types: [n]type = undefined;
    var attrs: [n]std.builtin.Type.Struct.FieldAttributes = undefined;
    const default_bound: ?*const BoundAggregate = null;
    for (0..base.field_names.len) |i| {
        names[i] = base.field_names[i];
        if (std.mem.eql(u8, base.field_names[i], "bound_aggregate")) {
            types[i] = ?*const BoundAggregate;
            attrs[i] = .{ .default_value_ptr = @ptrCast(&default_bound) };
        } else {
            types[i] = base.field_types[i];
            attrs[i] = base.field_attrs[i];
        }
    }
    for (0..extra.field_names.len) |i| {
        names[base.field_names.len + i] = extra.field_names[i];
        types[base.field_names.len + i] = extra.field_types[i];
        attrs[base.field_names.len + i] = extra.field_attrs[i];
    }
    break :blk @Struct(.auto, null, &names, &types, &attrs);
};

pub const empty_bound: BoundAggregate = .{ .calls = &.{}, .filter = null };

fn toMultiAggArgs(spec: TestMultiAggSpec, bound: *const BoundAggregate) MultiAggArgs {
    var args: MultiAggArgs = undefined;
    inline for (@typeInfo(MultiAggArgs).@"struct".field_names) |fname| {
        if (comptime std.mem.eql(u8, fname, "bound_aggregate")) {
            args.bound_aggregate = bound;
        } else {
            @field(args, fname) = @field(spec, fname);
        }
    }
    return args;
}

fn columnOrderFromSelect(arena: std.mem.Allocator, cols: ?[]const expr_ast.SelectColumn, explicit: ?[]const u8) !?[]const u8 {
    if (explicit != null) return explicit;
    const list = cols orelse return null;
    if (list.len == 0) return null;
    var buf: std.ArrayList(u8) = .empty;
    for (list, 0..) |col, i| {
        if (col.role != .named) return error.UnsupportedTestSelectCols;
        if (std.mem.indexOfScalar(u8, col.expr, ',') != null) return error.UnsupportedTestSelectCols;
        if (i > 0) try buf.appendSlice(arena, ", ");
        try buf.appendSlice(arena, col.expr);
        if (col.alias) |al| {
            try buf.appendSlice(arena, " AS ");
            try buf.appendSlice(arena, al);
        }
    }
    return buf.items;
}

pub fn bindFlags(arena: std.mem.Allocator, meta: *const schema.FileMetaData, opts: FlagOpts) !*const BoundAggregate {
    const col_order = try columnOrderFromSelect(arena, opts.select_cols, opts.column_order);
    const agg_opt: ?[]const u8 = if (opts.group_by != null and opts.aggregate.len == 0) null else opts.aggregate;
    const parsed = try meaning.ParsedQuery.parseFlags(arena, .{
        .aggregate = agg_opt,
        .group_by = opts.group_by,
        .filter = opts.filter,
        .column_order = col_order,
        .result_order = opts.result_order,
    });
    const str = meaning.SingleTableResolver.init(meta);
    const ptr = try arena.create(BoundAggregate);
    ptr.* = try meaning.bindAggregate(arena, &parsed, str.resolver(), .{
        .trust_stats = opts.trust_stats,
        .ledger = opts.ledger,
        .tree_plans = opts.tree_plans,
        .diag = opts.diag,
    });
    return ptr;
}

pub fn bindInputs(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    inputs: []const Input,
    metas_opt: ?[]const schema.FileMetaData,
    parallelism: usize,
    opts: FlagOpts,
) !*const BoundAggregate {
    var meta_arenas: []std.heap.ArenaAllocator = &.{};
    defer for (meta_arenas) |*ma| ma.deinit();
    const metas = metas_opt orelse switch (try scan_footers.parseFooters(arena, gpa, inputs, parallelism, &meta_arenas, null)) {
        .ok => |m| m,
        .failed => |f| {
            Diag.setInput(opts.diag, inputs[f.index].name, f.err);
            return switch (f.err) {
                error.EncryptedFile => error.EncryptedFile,
                error.ExternalColumnChunk => error.ExternalColumnChunk,
                error.InvalidDecimalType => error.InvalidDecimalType,
                else => error.NotParquet,
            };
        },
    };
    return bindFlags(arena, &metas[0], opts);
}

fn parseTestMetas(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    spec: TestMultiAggSpec,
    meta_arenas: *[]std.heap.ArenaAllocator,
) ![]const schema.FileMetaData {
    return switch (try scan_footers.parseFooters(
        arena,
        gpa,
        spec.inputs,
        spec.parallelism,
        meta_arenas,
        spec.profiler,
    )) {
        .ok => |m| m,
        .failed => |f| {
            Diag.setInput(spec.diag, spec.inputs[f.index].name, f.err);
            return switch (f.err) {
                error.EncryptedFile => error.EncryptedFile,
                error.ExternalColumnChunk => error.ExternalColumnChunk,
                error.InvalidDecimalType => error.InvalidDecimalType,
                else => error.NotParquet,
            };
        },
    };
}

fn prepareSpec(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    spec: TestMultiAggSpec,
    meta_arenas: *[]std.heap.ArenaAllocator,
) !struct { args: MultiAggArgs, bound: ?*const BoundAggregate } {
    if (spec.inputs.len == 0) return error.NoInputs;
    if (spec.bound_aggregate) |b| return .{ .args = toMultiAggArgs(spec, b), .bound = null };
    const metas = spec.metas orelse try parseTestMetas(gpa, arena, spec, meta_arenas);
    var args = toMultiAggArgs(spec, &empty_bound);
    args.metas = metas;
    if (metas.len > 1) try execute.validateAggregateSchemas(args, metas);
    const bound = try bindFlags(arena, &metas[0], .{
        .aggregate = spec.aggregate,
        .group_by = spec.group_by,
        .filter = spec.filter,
        .column_order = spec.column_order,
        .select_cols = args.select_cols,
        .result_order = args.result_order,
        .trust_stats = args.trust_stats,
        .ledger = args.ledger,
        .tree_plans = args.tuning.tree_plans,
        .diag = args.diag,
    });
    args.bound_aggregate = bound;
    return .{ .args = args, .bound = bound };
}

pub fn makeArgs(arena: std.mem.Allocator, spec: TestMultiAggSpec) !MultiAggArgs {
    const metas = spec.metas orelse return error.MissingMetas;
    const bound = try bindFlags(arena, &metas[0], .{
        .aggregate = spec.aggregate,
        .group_by = spec.group_by,
        .filter = spec.filter,
        .column_order = spec.column_order,
        .select_cols = spec.select_cols,
        .result_order = spec.result_order,
        .trust_stats = spec.trust_stats,
        .ledger = null,
        .tree_plans = spec.tuning.tree_plans,
        .diag = spec.diag,
    });
    return toMultiAggArgs(spec, bound);
}

pub fn makeArgsGpa(gpa: std.mem.Allocator, arena: std.mem.Allocator, spec: TestMultiAggSpec) !MultiAggArgs {
    if (spec.metas != null) return makeArgs(arena, spec);
    if (spec.inputs.len == 0) return toMultiAggArgs(spec, &empty_bound);
    var meta_arenas: []std.heap.ArenaAllocator = &.{};
    defer for (meta_arenas) |*ma| ma.deinit();
    const metas = try parseTestMetas(gpa, arena, spec, &meta_arenas);
    const check_args = toMultiAggArgs(spec, &empty_bound);
    if (metas.len > 1) try execute.validateAggregateSchemas(check_args, metas);
    const bound = try bindFlags(arena, &metas[0], .{
        .aggregate = spec.aggregate,
        .group_by = spec.group_by,
        .filter = spec.filter,
        .column_order = spec.column_order,
        .select_cols = spec.select_cols,
        .result_order = spec.result_order,
        .trust_stats = spec.trust_stats,
        .ledger = null,
        .tree_plans = spec.tuning.tree_plans,
        .diag = spec.diag,
    });
    return toMultiAggArgs(spec, bound);
}

pub fn runAgg(gpa: std.mem.Allocator, arena: std.mem.Allocator, spec: TestMultiAggSpec) !scan_result.MultiAggResult {
    var meta_arenas: []std.heap.ArenaAllocator = &.{};
    defer for (meta_arenas) |*ma| ma.deinit();
    const prep = try prepareSpec(gpa, arena, spec, &meta_arenas);
    defer if (prep.bound) |b| if (prep.args.ledger) |l| l.release(b.program_charged);
    return execute.runMultiAggregate(gpa, arena, prep.args);
}

pub fn explainAgg(gpa: std.mem.Allocator, arena: std.mem.Allocator, spec: TestMultiAggSpec) !plan_types.AggregateExplanation {
    var meta_arenas: []std.heap.ArenaAllocator = &.{};
    defer for (meta_arenas) |*ma| ma.deinit();
    const prep = try prepareSpec(gpa, arena, spec, &meta_arenas);
    defer if (prep.bound) |b| if (prep.args.ledger) |l| l.release(b.program_charged);
    return execute.explainAggregate(gpa, arena, prep.args);
}
