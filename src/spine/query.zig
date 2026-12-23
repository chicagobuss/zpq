//! The way in: SQL to an answer. Bind it, choose a plan, print the plan or run it.

const std = @import("std");
const c = @import("contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../core/diag.zig").Diag;
const bind = @import("meaning/bind.zig");
const Programs = @import("meaning/programs.zig").Programs;
const choose = @import("choose.zig");
const drive = @import("drive.zig");
const read = @import("read.zig");
const work = @import("work.zig");

pub const Admit = @import("meaning/admit.zig").Admit;
pub const Explain = @import("explain.zig").Explain;
pub const Transport = read.Transport;
pub const jsonl = @import("output/jsonl.zig");
pub const json = @import("output/json.zig");
pub const csv = @import("output/csv.zig");
pub const parquet = @import("output/parquet.zig");

test {
    _ = json;
    _ = csv;
}

/// A query that is bound and planned, and can run as often as you like.
pub const Query = struct {
    arena: std.heap.ArenaAllocator,
    parse: *lp.arena_t,
    programs: Programs,
    bound: c.Bound,
    plan: c.Plan,
    answer: c.Schema,
    transport: ?*Transport,

    /// `transport`: how to reach files that are not on this machine. `diag`: what an error was about.
    pub fn init(
        q: *Query,
        allocator: std.mem.Allocator,
        sql: []const u8,
        settings: choose.Settings,
        transport: ?*Transport,
        diag: ?*Diag,
    ) !void {
        q.arena = .init(allocator);
        errdefer q.arena.deinit();
        const arena = q.arena.allocator();
        q.parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        errdefer lp.arena_destroy(q.parse);
        q.programs = .{ .arena = arena, .parse = q.parse, .diag = diag };
        q.transport = transport;
        q.bound = try bind.bind(arena, &q.programs, .{ .ctx = transport, .describe = read.describe }, sql, settings.admit);
        q.plan = try choose.choose(arena, &q.bound, &q.programs, settings);
        q.answer = try answerOf(arena, &q.bound, &q.plan);
    }

    pub fn deinit(q: *Query) void {
        lp.arena_destroy(q.parse);
        q.arena.deinit();
    }

    /// The names and types of the answer's columns.
    pub fn schema(q: *const Query) c.Schema {
        return q.answer;
    }

    /// Steps work with FLOAT16 as DOUBLE, and it is written as that too, unless whole row groups are copied.
    fn answerOf(arena: std.mem.Allocator, bound: *const c.Bound, plan: *const c.Plan) !c.Schema {
        const fields = try arena.dupe(c.Field, bound.relations[bound.root.index()].schema);
        for (plan.attempts) |attempt| for (attempt.steps) |step| {
            if (step.op == .read and step.op.read.mode == .raw) return fields;
        };
        for (fields) |*field| if (field.meaning == .float and field.meaning.float == .f16) {
            field.meaning = c.Meaning.float64;
        };
        return fields;
    }

    /// Run it, and say which of the plan's attempts gave the answer.
    pub fn run(q: *const Query, allocator: std.mem.Allocator, sink: c.Sink) !usize {
        var state: c.Run = .{ .plan = &q.plan };
        const host: drive.Host = .{
            .allocator = allocator,
            .open = read.open,
            .transport = q.transport,
            .start = work.start,
        };
        drive.run(host, &state, sink) catch |err| {
            const last = &q.plan.attempts[state.attempt];
            if (err == error.ExceededMemoryBudget and last.budget.fixed) Diag.set(q.programs.diag, "", .{ .memory = .{
                .needed = state.short,
                .limit = last.budget.peak,
            } });
            return err;
        };
        return state.attempt;
    }
};
