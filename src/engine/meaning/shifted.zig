//! SUM(x + 5) is SUM(x) + 5 * count(x), and so is an AVG's. So all calls that add something to the same column are read
//! from one sum and one count, and a row is added up once for all of them.
//!
//! Only a call that can't fail is read that way: which error a query ends with goes by the first row that has one, and
//! nobody would come to that row. SUM over integers of up to 32 bits never fails because x + 5 is too large for x's
//! type, since what it adds up in has room for all of them. All others do, as anywhere else.
const std = @import("std");
const c = @import("../contract.zig");
const IntType = @import("../../core/expr/ast.zig").IntType;
const Programs = @import("programs.zig").Programs;

/// A column of whole numbers in up to 64 bits, and what is added to it.
pub const Shift = struct {
    slot: usize,
    by: i64 = 0,
    from: IntType,
    /// The type of the result, which it may not fit.
    to: IntType,

    fn canFail(s: Shift) bool {
        return s.from.maxValue() + s.by > s.to.maxValue() or s.from.minValue() + s.by < s.to.minValue();
    }

    /// Whether SUM adds these up without a look at the type of the result.
    fn hasRoom(s: Shift) bool {
        return switch (s.from) {
            .i8, .i16, .i32, .u8, .u16, .u32 => @abs(s.by) <= 1 << 62,
            .i64, .u64, .i128 => false,
        };
    }
};

/// Where the answer to a call comes from: what is added up and counted, and what is then added for each value.
pub const Source = struct { arg: c.ProgramId, plus: i64 };

/// By call: null if it needs a total of its own, or is no worse off with one. `fields` are those of the input.
pub fn sources(programs: *Programs, arena: std.mem.Allocator, fields: c.Schema, calls: []const c.Call) ![]const ?Source {
    const out = try arena.alloc(?Source, calls.len);
    @memset(out, null);
    const shifts = try arena.alloc(?Shift, calls.len);
    for (shifts, calls) |*shift, call| shift.* = switch (call.kind) {
        .sum, .avg, .avg_state_sum, .avg_state_count => found: {
            if (call.distinct) break :found null;
            const one = programs.shift(call.arg.?) orelse break :found null;
            break :found if (!one.canFail() or call.kind == .sum and one.hasRoom()) one else null;
        },
        else => null,
    };
    for (shifts, calls, 0..) |shift, call, first| {
        const slot = (shift orelse continue).slot;
        if (out[first] != null) continue;
        var bare: ?c.ProgramId = null;
        // Alone, one that can't fail would only get a count that it doesn't need.
        var worth = false;
        for (shifts[first..], calls[first..]) |other, its| {
            const one = other orelse continue;
            if (one.slot != slot or its.filter != call.filter) continue;
            if (one.by == 0) bare = its.arg;
            if (its.arg.? != call.arg.? or one.canFail()) worth = true;
        }
        if (!worth) continue;
        const arg = bare orelse try programs.column(fields, slot);
        for (shifts[first..], calls[first..], out[first..]) |other, its, *source| {
            const one = other orelse continue;
            if (one.slot == slot and its.filter == call.filter) source.* = .{ .arg = arg, .plus = one.by };
        }
    }
    return out;
}
