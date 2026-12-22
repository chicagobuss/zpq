//! Test-only helper for engine tests that express aggregate queries as flag fragments.
const std = @import("std");
const meaning = @import("../core/meaning.zig");
const bound_plan = @import("bound_plan.zig");
const meaning_plan = @import("meaning_plan.zig");
const types = @import("types.zig");
const aggregate = @import("aggregate.zig");

pub const TestQuerySpec = blk: {
    const base = @typeInfo(types.QueryArgs).@"struct";
    const extra = @typeInfo(struct {
        aggregate: ?[]const u8 = null,
        group_by: ?[]const u8 = null,
        column_order: ?[]const u8 = null,
        result_order: @import("../core/expr/ast.zig").ResultOrder = .{},
    }).@"struct";
    const n = base.field_names.len + extra.field_names.len;
    var names: [n][]const u8 = undefined;
    var field_types: [n]type = undefined;
    var attrs: [n]std.builtin.Type.Struct.FieldAttributes = undefined;
    for (0..base.field_names.len) |i| {
        names[i] = base.field_names[i];
        field_types[i] = base.field_types[i];
        attrs[i] = base.field_attrs[i];
    }
    for (0..extra.field_names.len) |i| {
        names[base.field_names.len + i] = extra.field_names[i];
        field_types[base.field_names.len + i] = extra.field_types[i];
        attrs[base.field_names.len + i] = extra.field_attrs[i];
    }
    break :blk @Struct(.auto, null, &names, &field_types, &attrs);
};

pub fn flagsSource(arena: std.mem.Allocator, input: meaning.FlagInput) error{OutOfMemory}!bound_plan.Source {
    const parsed = try arena.create(meaning.ParsedQuery);
    parsed.* = try meaning.ParsedQuery.parseFlags(arena, input);
    return meaning_plan.source(parsed);
}

pub fn queryArgs(arena: std.mem.Allocator, spec: TestQuerySpec) error{OutOfMemory}!types.QueryArgs {
    var args: types.QueryArgs = undefined;
    inline for (@typeInfo(types.QueryArgs).@"struct".field_names) |fname| {
        @field(args, fname) = @field(spec, fname);
    }
    if (args.plan_source == null and (spec.aggregate != null or spec.group_by != null)) {
        args.plan_source = try flagsSource(arena, .{
            .aggregate = spec.aggregate,
            .group_by = spec.group_by,
            .filter = args.filter,
            .column_order = spec.column_order,
            .result_order = spec.result_order,
        });
    } else if (args.kind() == .rows) {
        args.row_order = .of(spec.result_order);
    }
    return args;
}

pub fn runQuery(ctx: types.Context, spec: TestQuerySpec) !types.QueryResult {
    var arena = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena.deinit();
    return aggregate.runQuery(ctx, try queryArgs(arena.allocator(), spec));
}

pub fn explainAggregate(ctx: types.Context, arena: std.mem.Allocator, spec: TestQuerySpec) !types.AggregateExplanation {
    return aggregate.explainAggregate(ctx, arena, try queryArgs(arena, spec));
}
