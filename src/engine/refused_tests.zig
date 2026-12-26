//! Steps that say what they may not. None of them compiles: build.zig builds each one alone and checks the message.

const engine = @import("engine");
const c = engine.contract;
const stage = engine.stage;
const block = engine.work.block;

/// It sees the rows of one worker, so it can't know that those before them are complete.
pub const stops_the_phase_from_its_middle = struct {
    workers: []Worker,

    pub const Worker = struct {
        pub fn tile(_: *Worker, input: c.Tile) !stage.Reply(stops_the_phase_from_its_middle) {
            return .{ .enough = input.segment };
        }
    };
    pub fn deinit(_: *@This()) void {}
};

pub const has_more_but_no_way_to_ask = struct {
    workers: []Worker,

    pub const Worker = struct {
        pub fn tile(_: *Worker, input: c.Tile) !stage.Reply(has_more_but_no_way_to_ask) {
            return .{ .output = .{ .tile = input }, .flow = .more };
        }
    };
    pub fn deinit(_: *@This()) void {}
};

/// Draining begins when the last segment is through, and goes by worker. Its rows would have no place in the order.
pub const hands_out_rows_while_draining = struct {
    workers: []Worker,

    pub const Worker = struct {
        const Reply = stage.Reply(hands_out_rows_while_draining);

        pub fn tile(_: *Worker, _: c.Tile) !Reply {
            return .{};
        }
        pub fn drain(_: *Worker) !Reply {
            return .{ .output = .{ .tile = .{ .columns = &.{}, .len = 1 } } };
        }
    };
    pub fn seal(_: *@This()) !c.Outcome {
        return .streamed;
    }
    pub fn deinit(_: *@This()) void {}
};

/// The driver drains only the step a phase ends in, so this one's work would be left undone.
pub const drains_in_the_middle_of_a_phase = struct {
    workers: []Worker,

    pub const Worker = struct {
        pub fn tile(_: *Worker, _: c.Tile) !stage.Reply(drains_in_the_middle_of_a_phase) {
            return .{};
        }
        pub fn drain(_: *Worker) !c.Drained {
            return .done;
        }
    };
    pub fn deinit(_: *@This()) void {}
};

/// A row that a filter left out, or whose key is NULL, may have a code that no dictionary has.
pub const takes_codes_side_by_side_where_rows_are_missing = struct {
    workers: []Worker,
    counts: []u64,

    pub const Worker = struct {
        shared: *takes_codes_side_by_side_where_rows_are_missing,

        pub fn tile(w: *Worker, input: c.Tile) !stage.Reply(takes_codes_side_by_side_where_rows_are_missing) {
            const codes = block.Codes.of(input.columns[0]) orelse return .{ .flow = .{ .not_proven = .proof } };
            switch (codes.block(.of(&.{ 0, 1 }))) {
                .all => |all| for (all.each) |code| {
                    w.shared.counts[code] += 1;
                },
                .some => |some| for (some.loaded().?) |code| {
                    w.shared.counts[code] += 1;
                },
            }
            return .{};
        }
    };
    pub fn deinit(_: *@This()) void {}
};

const Step = @field(@This(), @import("case").name);

export fn start(step: *Step, out: *c.RunningStep) void {
    out.* = stage.running(Step, step);
}
