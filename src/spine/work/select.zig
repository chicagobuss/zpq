//! The rows step: WHERE or HAVING, then the SELECT list. It holds nothing, so what comes out is still in input order.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Select);
    errdefer a.destroy(s);
    s.* = .{ .plan = step.op.rows, .evaluator = evaluator, .lease = lease, .workers = try a.alloc(Select.Worker, workers) };
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers) };
    return stage.running(Select, s);
}

const Select = struct {
    plan: c.RowsPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    workers: []Worker,

    pub const Worker = struct {
        shared: *Select,
        /// What the last tile's result is made of. The next tile takes its place.
        scratch: Scratch,

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            const s = w.shared;
            w.scratch.clear();
            const lease: c.Lease = .{ .allocator = w.scratch.allocator(), .bytes = s.lease.bytes };
            var out = input;
            out.passed_filter = null;
            // The reader may have proven already that all these rows pass.
            if (s.plan.filter) |filter| if (input.passed_filter != filter) {
                const passes = try s.evaluator.eval(filter, input, lease);
                const keep = try lease.allocator.alloc(u64, (input.len + 63) / 64);
                @memset(keep, 0);
                var any = false;
                if (rows.columnType(passes) != .boolean) return error.ExpectedBooleanColumn;
                for (0..input.len) |row| if (rows.valid(input.keep, row)) {
                    if (rows.value(passes, row)) |v| if (v.boolean) {
                        keep[row >> 6] |= @as(u64, 1) << @truncate(row);
                        any = true;
                    };
                };
                if (!any) return .{};
                out.keep = keep;
            };
            if (s.plan.project) |proj| {
                const columns = try lease.allocator.alloc(c.Column, proj.len);
                for (columns, proj) |*column, program| column.* = try s.evaluator.eval(program, out, lease);
                out.columns = columns;
            }
            return .{ .output = .{ .tile = out } };
        }

        /// The reader has proven that all of an undecoded row group passes.
        pub fn frame(_: *Worker, input: c.Frame) !c.Reply {
            return .{ .output = .{ .frame = input } };
        }
    };

    pub fn seal(_: *Select) !c.Outcome {
        return .streamed;
    }

    pub fn deinit(s: *Select) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| w.scratch.deinit();
        a.free(s.workers);
        a.destroy(s);
    }
};
