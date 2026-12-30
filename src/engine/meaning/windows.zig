//! What a window call says, read off the parser's tree: which function it is, over which rows, in which order.
//!
//! Only what is written there. What the arguments are and of which type is the binder's.
const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");
const Node = tree.Node;
const list = tree.list;

pub const Function = union(enum) {
    row_number,
    rank,
    dense_rank,
    percent_rank,
    cume_dist,
    ntile: u32,
    /// `lag` and `lead`: so many rows further on, or before.
    away: i64,
    /// `first_value`, `last_value` and `nth_value`: which place of the frame.
    nth: struct { n: u32, from_end: bool = false },
    total: @FieldType(c.Call, "kind"),
};

pub const Over = struct {
    function: Function,
    partition: []const *Node,
    /// Terms of ORDER BY.
    order: []const *Node,
    frame: c.WindowFrame,
    /// Where the frame begins or ends by a distance in the values of the order. `frame` doesn't say it, as it is a
    /// program.
    distances: [2]?Distance,

    /// Whether the answers are the same in whatever order the rows of a partition are.
    pub fn anyOrder(own: Over) bool {
        return own.function == .total and own.frame.start == .edge and own.frame.end == .edge;
    }
};

/// A number or an INTERVAL. The binder adds it to the key of the order, or takes it off.
pub const Distance = struct { by: *Node, before: bool };

pub const Refused = error{WindowNotSupported};

/// `diag` says why there is no window like this one.
pub fn refuse(diag: ?*Diag, comptime sentence: []const u8, args: anytype) Refused {
    Diag.refuse(diag, sentence, args);
    return error.WindowNotSupported;
}

pub fn read(node: *const Node, diag: ?*Diag) Refused!Over {
    const call = node.u.function;
    if (call.distinct != 0) return refuse(diag, "DISTINCT in a window function is not supported", .{});
    if (call.filter != null) return refuse(diag, "FILTER on a window function is not supported", .{});
    if (call.order_by.count > 0)
        return refuse(diag, "ORDER BY inside a window function's arguments is not supported", .{});
    if (tree.unread(call, &.{ "name", "args", "over", "distinct", "filter", "order_by" })) |what|
        return refuse(diag, "{s} on a window function is not supported", .{what});
    const name = std.mem.span(call.name);
    const args = list(call.args);
    const spec: *const Node = call.over;
    if (spec.kind != lp.LP_WINDOW_DEF) return refuse(diag, "a named window is not supported", .{});
    const def = spec.u.window_def;
    if (tree.unread(def, &.{ "partition_by", "order_by", "frame" }) != null)
        return refuse(diag, "a named window is not supported", .{});
    const order = list(def.order_by);
    for (order) |term| if (tree.unread(term.u.order_term, &.{ "expr", "direction", "nulls" })) |what|
        return refuse(diag, "{s} in a window's ORDER BY is not supported", .{what});

    const which = std.meta.stringToEnum(Name, blk: {
        var small: [16]u8 = undefined;
        break :blk if (name.len <= small.len) std.ascii.lowerString(&small, name) else "";
    }) orelse return refuse(diag, "the window function {s} is not supported (" ++
        "row_number, rank, dense_rank, percent_rank, cume_dist, ntile, lag, lead, first_value, last_value, " ++
        "nth_value, sum, count, avg, min and max are)", .{name});
    switch (which) {
        .row_number, .rank, .dense_rank, .percent_rank, .cume_dist => if (args.len != 0)
            return refuse(diag, "{s} takes no arguments", .{name}),
        .lag, .lead => if (args.len < 1 or args.len > 3)
            return refuse(diag, "{s} takes a value, an offset and a default", .{name}),
        .first_value, .last_value, .nth_value => {
            const want: usize = if (which == .nth_value) 2 else 1;
            if (args.len != want) return refuse(diag, "{s} takes {d} argument(s)", .{ name, want });
        },
        .ntile => if (args.len != 1) return refuse(diag, "ntile takes the number of buckets", .{}),
        .sum, .avg, .min, .max, .count => if (args.len > 1) {
            return refuse(diag, "{s} takes one argument", .{name});
        } else if (which != .count and args.len == 0) return refuse(diag, "{s}(*) is not supported", .{name}),
    }
    for (args) |arg| if (arg.kind == lp.LP_EXPR_STAR and which != .count)
        return refuse(diag, "{s}(*) is not supported", .{name});
    const function: Function = switch (which) {
        .row_number => .row_number,
        .rank => .rank,
        .dense_rank => .dense_rank,
        .percent_rank => .percent_rank,
        .cume_dist => .cume_dist,
        .ntile => .{ .ntile = try wholeNumber(args[0], 1, "the number of buckets of ntile", diag) },
        .lag, .lead => blk: {
            const by: i64 = if (args.len < 2) 1 else try wholeNumber(args[1], 0, "the offset of lag / lead", diag);
            break :blk .{ .away = if (which == .lag) -by else by };
        },
        .first_value => .{ .nth = .{ .n = 1 } },
        .last_value => .{ .nth = .{ .n = 1, .from_end = true } },
        .nth_value => .{ .nth = .{ .n = try wholeNumber(args[1], 1, "the n of nth_value", diag) } },
        inline .sum, .count, .avg, .min, .max => |kind| .{ .total = @field(@FieldType(c.Call, "kind"), @tagName(kind)) },
    };

    const written: Frame = if (def.frame == null) .{} else try readFrame(def.frame, diag);
    var frame = written.frame;
    const by_distance = written.distances[0] != null or written.distances[1] != null;
    if (by_distance and order.len != 1)
        return refuse(diag, "a RANGE frame with an offset needs exactly one ORDER BY key", .{});
    switch (function) {
        .nth, .total => {},
        // The grammar gives every window a frame, so one that isn't the usual one was written there.
        else => if (by_distance or !std.meta.eql(frame, c.WindowFrame{}))
            return refuse(diag, "a frame on {s} is not supported", .{name}),
    }
    // Without an order all rows of the partition are peers.
    if (order.len == 0 and !frame.rows) frame = .whole;
    if (frame.start == .edge and frame.end == .edge) frame.rows = false;
    return .{
        .function = function,
        .partition = list(def.partition_by),
        .order = order,
        .frame = frame,
        .distances = written.distances,
    };
}

const Name = enum { row_number, rank, dense_rank, percent_rank, cume_dist, ntile, lag, lead, first_value, last_value, nth_value, sum, count, avg, min, max };

/// Whether `name` is a window-only function (one that requires `OVER (...)`).
pub fn isWindowOnly(name: []const u8) bool {
    var small: [16]u8 = undefined;
    const low = if (name.len <= small.len) std.ascii.lowerString(&small, name) else return false;
    const which = std.meta.stringToEnum(Name, low) orelse return false;
    return switch (which) {
        .sum, .count, .avg, .min, .max => false,
        else => true,
    };
}

fn wholeNumber(node: *const Node, least: u32, comptime what: []const u8, diag: ?*Diag) Refused!u32 {
    if (node.kind != lp.LP_EXPR_LITERAL_INT)
        return refuse(diag, what ++ " must be a whole number written in the query", .{});
    const n = std.fmt.parseInt(u32, std.mem.span(node.u.literal.value), 10) catch
        return refuse(diag, what ++ " is out of range", .{});
    return if (n < least) refuse(diag, what ++ " must be at least {d}", .{least}) else n;
}

/// Whether a whole number, with a minus before it or not, is one of so many bits.
pub fn fits(node: *const Node, negative: bool, bits: u8, signed: bool) bool {
    const size = std.fmt.parseInt(i256, std.mem.span(node.u.literal.value), 10) catch return false;
    const n = if (negative) -size else size;
    const one: i256 = 1;
    return if (signed)
        n >= -(one << (bits - 1)) and n < one << (bits - 1)
    else
        n >= 0 and n < one << bits;
}

const Frame = struct { frame: c.WindowFrame = .{}, distances: [2]?Distance = .{ null, null } };

const edges_only = "a window frame cannot start at UNBOUNDED FOLLOWING or end at UNBOUNDED PRECEDING";
const floating = "a RANGE offset written as a floating-point number is not supported";
const negative_offset = "a negative RANGE offset is an error in DuckDB, and is not supported";
const not_written = "a RANGE offset must be a number or an INTERVAL written in the query";

fn readFrame(node: *const Node, diag: ?*Diag) Refused!Frame {
    const written = node.u.window_frame;
    if (written.exclude != lp.LP_EXCLUDE_NONE and written.exclude != lp.LP_EXCLUDE_NO_OTHERS)
        return refuse(diag, "EXCLUDE in a window frame is not supported", .{});
    if (written.type == lp.LP_FRAME_GROUPS) return refuse(diag, "GROUPS frames are not supported", .{});
    const rows = written.type == lp.LP_FRAME_ROWS;
    var bounds: [2]c.WindowFrame.End = undefined;
    var distances: [2]?Distance = .{ null, null };
    var classes: [2]u8 = undefined;
    for ([_]?*const Node{ written.start, written.end }, &bounds, &classes, 0..) |one, *bound, *class, i| {
        const said = (one orelse {
            bound.* = .here;
            class.* = 2;
            continue;
        }).u.frame_bound;
        class.* = switch (said.type) {
            lp.LP_BOUND_UNBOUNDED_PRECEDING => 0,
            lp.LP_BOUND_PRECEDING => 1,
            lp.LP_BOUND_CURRENT_ROW => 2,
            lp.LP_BOUND_FOLLOWING => 3,
            else => 4,
        };
        // It begins at one edge and ends at the other.
        if (class.* == 0 and i == 1 or class.* == 4 and i == 0)
            return refuse(diag, edges_only, .{});
        bound.* = switch (class.*) {
            0, 4 => .edge,
            2 => .here,
            else => bound: {
                if (!rows) {
                    switch (said.expr.*.kind) {
                        lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_INTERVAL => {},
                        lp.LP_EXPR_LITERAL_FLOAT => if (std.mem.indexOfAny(u8, std.mem.span(said.expr.*.u.literal.value), "eE") != null)
                            return refuse(diag, floating, .{}),
                        lp.LP_EXPR_UNARY_OP => return refuse(diag, negative_offset, .{}),
                        else => return refuse(diag, not_written, .{}),
                    }
                    distances[i] = .{ .by = said.expr, .before = class.* == 1 };
                    break :bound .here;
                }
                const n: i64 = try wholeNumber(said.expr, 0, "a frame offset", diag);
                break :bound .{ .by = if (class.* == 1) -n else n };
            },
        };
    }
    if (classes[0] > classes[1]) return refuse(diag, "this window frame starts after it ends", .{});
    return .{ .frame = .{ .rows = rows, .start = bounds[0], .end = bounds[1] }, .distances = distances };
}
