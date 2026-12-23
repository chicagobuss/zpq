//! Which engine runs a query. That is decided here and nowhere else, once for each query and before anything is read.
//! All that counts is what is asked for. Files, their schemas, the memory and the workers are never passed in, so the
//! choice can't depend on them. And what one engine fails at or refuses never goes to the other.

const std = @import("std");
const build_options = @import("build_options");
const system = @import("../core/system.zig");
const Diag = @import("../core/diag.zig").Diag;

pub const Engine = enum {
    /// src/spine, the new one. `--explain` calls it that too.
    spine,
    /// src/engine
    today,
};

/// The engine for whoever doesn't ask for one.
pub const default: Engine = .today;

/// What can be asked for beside the query itself that the new engine can't do yet, or not as fast. What it can't do of
/// a query's own meaning it refuses by name where it finds that out.
pub const Gap = enum {
    fanout_command,
    fan_out,
    request_without_sql,
    remote_output,
    arrow,
    parquet_version,
    compress_priority,
    row_group_size,
    row_group_bytes,
    no_bloom_filters,
    bloom_filter,
    trust_stats,
    row_groups,
    profile,
    profile_summary,
    stage_timestamps,
    parquet_not_copied,

    /// The same words for a flag of the command line and a field of a request.
    pub fn name(gap: Gap) []const u8 {
        return switch (gap) {
            .fanout_command => "The command fanout",
            .fan_out => "A request with a plan, or for a part of an aggregate",
            .request_without_sql => "A request without SQL",
            .remote_output => "Output to S3 or Azure",
            .arrow => "Arrow output",
            .parquet_version => "The option parquet-version",
            .compress_priority => "The option compress-priority",
            .row_group_size => "The option row-group-size",
            .row_group_bytes => "The option row-group-bytes",
            .no_bloom_filters => "The option no-bloom-filters",
            .bloom_filter => "The option bloom-filter",
            .trust_stats => "The option trust-stats",
            .row_groups => "The option row-groups",
            .profile => "The option profile",
            .profile_summary => "The option profile-summary",
            .stage_timestamps => "The option stage-timestamps",
            .parquet_not_copied => "Writing Parquet other than as a plain copy",
        };
    }
};

pub const Gaps = std.EnumSet(Gap);

/// The gaps for which today's engine still runs. This list is all of them: nothing else gets there by another way.
/// `fanout_command` says what the program does. It isn't an exception that somebody decided on, and any other name here
/// has to be one: a query with that gap goes to today's engine whole, with all the SQL that one knows.
pub const kept: Gaps = .initOne(.fanout_command);

/// The new engine can do these, only slower than today's. So nobody is ever refused for them.
const slower: Gaps = .initOne(.parquet_not_copied);

/// The engine for a query that needs `gaps`, or `error.UnsupportedQuery` with the name of the first one in `diag`.
/// Whoever asks for an engine gets that one or a refusal: the exceptions are only for those who don't.
pub fn choose(asked: ?Engine, gaps: Gaps, diag: ?*Diag) error{UnsupportedQuery}!Engine {
    // A program built without the SQL parser has only the one engine.
    if (!build_options.enable_sql) return .today;
    switch (decide(asked orelse default, if (asked == null) kept else .empty, gaps)) {
        .run => |engine| return engine,
        .refuse => |gap| {
            Diag.set(diag, "", .{ .unsupported = .of(gap.name()) });
            return error.UnsupportedQuery;
        },
    }
}

const Decision = union(enum) { run: Engine, refuse: Gap };

/// If several gaps are in the way, the one that comes first in `Gap` is named, whatever the order they were found in.
fn decide(engine: Engine, exceptions: Gaps, gaps: Gaps) Decision {
    if (engine == .today) return .{ .run = .today };
    var refused = gaps.differenceWith(exceptions).differenceWith(slower).iterator();
    if (refused.next()) |gap| return .{ .refuse = gap };
    return .{ .run = if (gaps.intersectWith(exceptions).count() > 0) .today else .spine };
}

/// `ZPQ_ENGINE=spine` or `today`, so that tests can run both engines of one program. Only programs built for tests
/// (`-Dengine-switch`) look at it: what somebody left in the environment must not choose the engine of a release.
pub fn forTests(env: std.process.Environ) error{UnknownEngine}!?Engine {
    if (!build_options.engine_switch) return null;
    const word = system.winEnvValue(env, "ZPQ_ENGINE") orelse return null;
    return std.meta.stringToEnum(Engine, word) orelse error.UnknownEngine;
}

const t = std.testing;

test "the new engine runs what it can do, and the rest is refused by name" {
    try t.expectEqual(Decision{ .run = .spine }, decide(.spine, .empty, .empty));
    try t.expect(kept.eql(.initOne(.fanout_command))); // another name takes a decision first
    for (std.enums.values(Gap)) |gap| {
        if (slower.contains(gap)) {
            try t.expectEqual(Decision{ .run = .spine }, decide(.spine, .empty, .initOne(gap)));
            continue;
        }
        try t.expectEqual(Decision{ .refuse = gap }, decide(.spine, .empty, .initOne(gap)));
        var diag: Diag = .{};
        try t.expectError(error.UnsupportedQuery, choose(.spine, .initOne(gap), &diag));
        try t.expectEqualStrings(gap.name(), diag.detail.unsupported.get());
        // Whoever asks for today's engine gets it, and so does whoever asks for none if the gap is an exception.
        try t.expectEqual(Engine.today, try choose(.today, .initOne(gap), null));
        if (kept.contains(gap)) try t.expectEqual(Engine.today, try choose(null, .initOne(gap), null));
    }
}

test "an exception lets through nothing but itself, in whatever order gaps are found" {
    for (std.enums.values(Gap)) |kept_one| {
        const exceptions: Gaps = .initOne(kept_one);
        try t.expectEqual(Decision{ .run = .spine }, decide(.spine, exceptions, .empty));
        try t.expectEqual(Decision{ .run = .today }, decide(.spine, exceptions, exceptions));
        for (std.enums.values(Gap)) |other| if (other != kept_one) {
            var one_way: Gaps = .empty;
            one_way.insert(kept_one);
            one_way.insert(other);
            var other_way: Gaps = .empty;
            other_way.insert(other);
            other_way.insert(kept_one);
            const want: Decision = if (slower.contains(other)) .{ .run = .today } else .{ .refuse = other };
            try t.expectEqual(want, decide(.spine, exceptions, one_way));
            try t.expectEqual(want, decide(.spine, exceptions, other_way));
        };
    }
}

test "tests can choose the engine, and only by a word that is one" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const nothing = [0:null]?[*:0]const u8{};
    try t.expectEqual(null, try forTests(.{ .block = .{ .slice = &nothing } }));
    for ([_]struct { [*:0]const u8, error{UnknownEngine}!?Engine }{
        .{ "ZPQ_ENGINE=spine", .spine },
        .{ "ZPQ_ENGINE=today", .today },
        .{ "ZPQ_ENGINE=", error.UnknownEngine },
        .{ "ZPQ_ENGINE=new", error.UnknownEngine },
    }) |case| {
        const env = [1:null]?[*:0]const u8{case[0]};
        try t.expectEqual(case[1], forTests(.{ .block = .{ .slice = &env } }));
    }
}
