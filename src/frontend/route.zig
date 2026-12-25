//! Which engine runs a query. That is decided here and nowhere else, once for each query and before anything is read.
//! All that counts is what is asked for: the options, and the text of the query. Files, their schemas, the memory and
//! the workers are never passed in, so the choice can't depend on them. And what one engine fails at or refuses never
//! goes to the other.

const std = @import("std");
const build_options = @import("build_options");
const system = @import("../core/system.zig");
const Diag = @import("../core/diag.zig").Diag;
const forms = if (build_options.enable_sql) @import("../spine/query.zig").forms else struct {
    pub const Statement = void;
    pub const Form = void;
};

pub const Statement = forms.Statement;

pub const Engine = enum {
    /// src/spine, the new one. `--explain` calls it that too.
    spine,
    /// src/engine
    today,
};

/// The engine for whoever doesn't ask for one.
pub const default: Engine = .spine;

/// What can be asked for beside the query itself that the new engine can't do yet, or not in full. What it can't do of
/// a query's own meaning it refuses by name where it finds that out.
pub const Gap = enum {
    fanout_json_join,
    legacy_worker,
    stage_timestamps,
    parquet_output,

    /// The same words for a flag of the command line and a field of a request.
    pub fn name(gap: Gap) []const u8 {
        return switch (gap) {
            .fanout_json_join => "A JSON join in a fanout request",
            .legacy_worker => "A request with a plan or row_groups, or for a part of an aggregate",
            .stage_timestamps => "The option stage-timestamps",
            .parquet_output => "Parquet output",
        };
    }
};

pub const Gaps = std.EnumSet(Gap);

/// What today's engine still runs: a query with one of these goes there whole, with whatever else is in it.
const Exceptions = struct {
    gaps: Gaps = .empty,
    /// What can stand in a query, for as long as the new engine lacks it.
    forms: []const forms.Form = &.{},
};

/// These are all of them: nothing else gets to today's engine by another way. They cover JSON joins, the original worker
/// protocol and explicit row group ranges. Any other name here has to be an exception that somebody decided on.
const kept: Exceptions = .{ .gaps = .initMany(&.{ .fanout_json_join, .legacy_worker }) };

comptime {
    for (kept.forms) |form| if (!form.missing())
        @compileError("the new engine has this now, or nobody can recognize it: " ++ form.name());
}

/// The new engine does these, only not everything about them. It refuses what it can't do when it gets there, so nobody
/// is refused for them here: by themselves they are only names that an exception can have.
const partly: Gaps = .initOne(.parquet_output);

/// Whether a query that can have these gaps, and no others, may get to today's engine in this program. Whoever would call
/// that engine asks here first, while compiling. So a program without a way to it doesn't contain it, and gets it back
/// with the first exception that needs it.
pub fn reachesToday(comptime gaps: Gaps) bool {
    // Tests ask for an engine by name, and without the SQL parser there is no other one.
    if (build_options.engine_switch or !build_options.enable_sql) return true;
    return keeps(kept, gaps);
}

fn keeps(exceptions: Exceptions, gaps: Gaps) bool {
    return exceptions.forms.len > 0 or exceptions.gaps.intersectWith(gaps).count() > 0;
}

/// Refuses a query by the name of what this program can't do. Without one, that is to run today's engine.
pub fn refuse(what: ?[]const u8, diag: ?*Diag) error{UnsupportedQuery} {
    Diag.set(diag, "", .{ .unsupported = .of(what orelse "Today's engine") });
    return error.UnsupportedQuery;
}

pub const Choice = struct {
    engine: Engine,
    /// The exception that sent the query to today's engine.
    because: ?[]const u8 = null,
};

/// The engine for a query that needs `gaps`, or `error.UnsupportedQuery` with the name of the first one in `diag`.
/// Whoever asks for an engine gets that one or a refusal: the exceptions are only for those who don't.
pub fn choose(gpa: std.mem.Allocator, asked: ?Engine, gaps: Gaps, statement: ?Statement, diag: ?*Diag) !Choice {
    // A program built without the SQL parser has only the one engine.
    if (!build_options.enable_sql) return .{ .engine = .today };
    return decide(gpa, asked orelse default, if (asked == null) kept else .{}, gaps, statement, diag);
}

/// Fan-out has its own request forms. Choose once, before opening a connection.
pub fn fanout(gpa: std.mem.Allocator, env: std.process.Environ, json_join: bool) !Engine {
    const asked = try forTests(env);
    if (!build_options.enable_sql and asked == .spine) return error.UnsupportedQuery;
    const gaps: Gaps = if (json_join) .initOne(.fanout_json_join) else .empty;
    return (try choose(gpa, asked, gaps, null, null)).engine;
}

test "fanout chooses the original protocol only for a JSON join" {
    try std.testing.expectEqual(Engine.today, try fanout(std.testing.allocator, .empty, true));
    if (build_options.enable_sql) try std.testing.expectEqual(default, try fanout(std.testing.allocator, .empty, false));
}

/// A gap that is no exception refuses the query, whatever else it asks for. If there are several, the one that comes
/// first in `Gap` is named, whatever the order they were found in. The text is only read if it can make a difference.
fn decide(
    gpa: std.mem.Allocator,
    engine: Engine,
    exceptions: Exceptions,
    gaps: Gaps,
    statement: ?Statement,
    diag: ?*Diag,
) !Choice {
    if (engine == .today) return .{ .engine = .today };
    var refused = gaps.differenceWith(exceptions.gaps).differenceWith(partly).iterator();
    if (refused.next()) |gap| return refuse(gap.name(), diag);
    var excepted = gaps.intersectWith(exceptions.gaps).iterator();
    if (excepted.next()) |gap| return .{ .engine = .today, .because = gap.name() };
    if (exceptions.forms.len > 0) if (statement) |asked|
        if (try forms.first(gpa, asked, exceptions.forms, diag)) |form|
            return .{ .engine = .today, .because = form.name() };
    return .{ .engine = .spine };
}

/// `ZPQ_ENGINE=spine` or `today`, so that tests can run both engines of one program. Only programs built for tests
/// (`-Dengine-switch`) look at it: what somebody left in the environment must not choose the engine of a release.
pub fn forTests(env: std.process.Environ) error{UnknownEngine}!?Engine {
    if (!build_options.engine_switch) return null;
    const word = system.winEnvValue(env, "ZPQ_ENGINE") orelse return null;
    return std.meta.stringToEnum(Engine, word) orelse error.UnknownEngine;
}

/// What a profile and a JSON summary call the engine that they are about, in programs where `ZPQ_ENGINE` chooses. Whoever
/// compares the two engines needs it: their answers are the same, so only this shows that both of them ran.
pub fn nameForTests(engine: Engine) ?[]const u8 {
    return if (build_options.engine_switch) @tagName(engine) else null;
}

/// The name as the last field of a JSON object: a summary, or the response to a request.
pub fn writeNameForTests(w: anytype, engine: Engine) !void {
    if (nameForTests(engine)) |name| try w.print(",\"engine\":\"{s}\"", .{name});
}

const t = std.testing;

const spine: Choice = .{ .engine = .spine };

fn today(because: []const u8) Choice {
    return .{ .engine = .today, .because = because };
}

/// What `decide` says about a query for the new engine, the name of what it refuses it for included.
fn expect(want: union(enum) { choice: Choice, refused: Gap }, exceptions: Exceptions, gaps: Gaps, sql: ?[]const u8) !void {
    const statement: ?Statement = if (sql) |text| .{ .query = .{ .sql = text } } else null;
    var diag: Diag = .{};
    const got = decide(t.allocator, .spine, exceptions, gaps, statement, &diag);
    switch (want) {
        .choice => |choice| try t.expectEqualDeep(choice, try got),
        .refused => |gap| {
            try t.expectError(error.UnsupportedQuery, got);
            try t.expectEqualStrings(gap.name(), diag.detail.unsupported.get());
        },
    }
}

test "the new engine runs what it can do, and the rest is refused by name" {
    if (!build_options.enable_sql) return error.SkipZigTest;
    // Another name takes a decision first.
    try t.expect(kept.gaps.eql(.initMany(&.{ .fanout_json_join, .legacy_worker })));
    try t.expectEqual(0, kept.forms.len);

    try expect(.{ .choice = spine }, .{}, .empty, null);
    for (std.enums.values(Gap)) |gap| {
        const only: Gaps = .initOne(gap);
        // Whoever asks for today's engine gets it, whatever the query needs.
        try t.expectEqualDeep(Choice{ .engine = .today }, try choose(t.allocator, .today, only, null, null));
        if (partly.contains(gap)) {
            try expect(.{ .choice = spine }, .{}, only, null);
            continue;
        }
        try expect(.{ .refused = gap }, .{}, only, null);
        // Whoever asks for the new one gets no exception.
        try t.expectError(error.UnsupportedQuery, choose(t.allocator, .spine, only, null, null));
    }
}

test "an exception lets through nothing but itself, in whatever order gaps are found" {
    if (!build_options.enable_sql) return error.SkipZigTest;
    for (std.enums.values(Gap)) |kept_one| {
        const exceptions: Exceptions = .{ .gaps = .initOne(kept_one) };
        try expect(.{ .choice = spine }, exceptions, .empty, null);
        try expect(.{ .choice = today(kept_one.name()) }, exceptions, .initOne(kept_one), null);
        for (std.enums.values(Gap)) |other| if (other != kept_one) {
            var one_way: Gaps = .empty;
            one_way.insert(kept_one);
            one_way.insert(other);
            var other_way: Gaps = .empty;
            other_way.insert(other);
            other_way.insert(kept_one);
            for ([_]Gaps{ one_way, other_way }) |both| if (partly.contains(other))
                try expect(.{ .choice = today(kept_one.name()) }, exceptions, both, null)
            else
                try expect(.{ .refused = other }, exceptions, both, null);
        };
    }
}

test "a query with an exception in it goes to today's engine whole" {
    if (!build_options.enable_sql) return error.SkipZigTest;
    const exceptions: Exceptions = .{ .gaps = .initOne(.stage_timestamps), .forms = &.{.{ .function = "median" }} };
    const nothing = "SELECT x FROM 't'";
    const median = "SELECT median(x) AS m FROM 't'";
    // var_samp is none, and median takes it along, whichever comes first.
    for ([_][]const u8{
        median,
        "SELECT median(x) AS m, var_samp(x) AS v FROM 't'",
        "SELECT var_samp(x) AS v, median(x) AS m FROM 't'",
        "WITH unused AS (SELECT median(x) AS m FROM 't') SELECT x FROM 't'",
    }) |sql| {
        try expect(.{ .choice = today("median") }, exceptions, .empty, sql);
        // An option that is no exception refuses it all the same.
        try expect(.{ .refused = .legacy_worker }, exceptions, .initOne(.legacy_worker), sql);
    }
    try expect(.{ .choice = spine }, exceptions, .empty, nothing);
    try expect(.{ .choice = spine }, exceptions, .empty, "SELECT var_samp(x) AS v FROM 't'");
    // A CSV file is one by its name, or because --input-format says so.
    const csv: Exceptions = .{ .forms = &.{.csv_input} };
    try expect(.{ .choice = today("CSV input") }, csv, .empty, "SELECT x FROM 't.csv'");
    try expect(.{ .choice = spine }, csv, .empty, nothing);
    // An option that is one is enough by itself.
    try expect(.{ .choice = today(Gap.stage_timestamps.name()) }, exceptions, .initOne(.stage_timestamps), nothing);
    // What is no statement ends here. With no form to look for, nobody reads it.
    const broken: Statement = .{ .query = .{ .sql = "SELEC x" }, .admit = .{ .report = quiet } };
    try t.expectError(error.SqlParseError, decide(t.allocator, .spine, exceptions, .empty, broken, null));
    try t.expectEqualDeep(spine, try decide(t.allocator, .spine, .{}, .empty, broken, null));
}

fn quiet(_: []const u8) void {}

test "a program has today's engine where an exception leads to it" {
    for ([_]struct { Exceptions, Gaps, bool }{
        .{ .{}, .full, false },
        .{ kept, .empty, false },
        .{ kept, .initMany(&.{ .stage_timestamps, .parquet_output }), false },
        .{ kept, .initMany(&.{ .parquet_output, .legacy_worker }), true },
        .{ .{ .gaps = .initOne(.parquet_output) }, .initOne(.parquet_output), true },
    }) |case| try t.expectEqual(case[2], keeps(case[0], case[1]));
    // This one was built for tests, so they can ask for it by name.
    try t.expect(reachesToday(.empty));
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
