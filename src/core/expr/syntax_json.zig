//! A `syntax` tree from the JSON of a request.
const std = @import("std");
const syntax = @import("syntax.zig");
const limits = @import("../limits.zig");

/// The join of a fan-out request. It names tables and columns, and whoever binds it says whether they are there.
pub fn join(
    a: std.mem.Allocator,
    value: std.json.Value,
) error{ OutOfMemory, PlanTooDeep, InvalidBoundPlan }!syntax.Join {
    try checkDepth(value, 0);
    return std.json.parseFromValueLeaky(syntax.Join, a, value, .{}) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return error.InvalidBoundPlan;
    };
}

pub fn checkDepth(value: std.json.Value, depth: usize) error{PlanTooDeep}!void {
    // Tagged nodes add object/array wrappers around the bounded expression and predicate trees.
    if (depth > limits.default.planJsonDepth()) return error.PlanTooDeep;
    switch (value) {
        .array => |array| for (array.items) |v| try checkDepth(v, depth + 1),
        .object => |object| for (object.values()) |v| try checkDepth(v, depth + 1),
        else => {},
    }
}
