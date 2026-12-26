const std = @import("std");
const core_memory = @import("../memory.zig");
const scan_output = @import("output.zig");
const AggOutput = scan_output.AggOutput;
const testing = std.testing;
test "STRGROUP returned output detaches a query-local arena ledger exactly once" {
    var budget: core_memory.SharedBudget = .{ .limit = 1024 };
    _ = budget.drawExact(128).?;
    var output: AggOutput = .{ .arena_ledger = &budget, .arena_credit = 128 };
    output.detachArenaLedger();
    try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    _ = budget.drawExact(32).?;
    output.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 32), budget.used.load(.monotonic));
    budget.release(32);
}
