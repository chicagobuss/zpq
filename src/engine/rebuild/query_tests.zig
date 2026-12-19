//! Tests of the private SQL entry in query.zig, through `run` and `runWith` alone.

const std = @import("std");
const linux = @import("builtin").os.tag == .linux;
const query = @import("query.zig");
const local_fs = @import("../../local_fs.zig");
const core_memory = @import("../../core/memory.zig");
const run = query.run;
const runWith = query.runWith;
const Decline = query.Decline;
const Side = query.Side;
const Stats = query.Stats;
const testing = std.testing;

/// Fixture paths in the repository root (the core test runner's working directory).
fn fixtureSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var resolved = sql;
    inline for (.{ "probe", "probe_swapped", "build", "big", "build_two_groups" }) |name| {
        const path = "'src/engine/rebuild/testdata/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ "'", path);
    }
    return resolved;
}

const Ran = struct { text: []u8, stats: Stats };

fn runText(sql: []const u8, limit: usize, selective: bool, why: *?Decline) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    // Whatever the outcome, the query gives back everything it drew.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit) catch @panic("ledger overdrawn");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const resolved = try fixtureSql(arena.allocator(), sql);
    var answer = try runWith(testing.allocator, &ledger, resolved, why, .{ .selective = selective });
    defer answer.deinit();
    return .{ .text = try answer.json(testing.allocator), .stats = answer.stats };
}

fn expectAnswer(want: []const u8, probe: Side, sql: []const u8) !Stats {
    var why: ?Decline = null;
    const plain = try runText(sql, 64 << 20, false, &why);
    defer testing.allocator.free(plain.text);
    try testing.expectEqualStrings(want, plain.text);
    try testing.expectEqual(probe, plain.stats.probe);
    // The filter is off unless asked for: every kept row reaches the hash probe.
    try testing.expectEqual(plain.stats.kept, plain.stats.probed);
    const filtered = try runText(sql, 64 << 20, true, &why);
    defer testing.allocator.free(filtered.text);
    try testing.expectEqualStrings(want, filtered.text);
    try testing.expectEqual(plain.stats.pairs, filtered.stats.pairs);
    try testing.expectEqual(plain.stats.kept, filtered.stats.kept);
    try testing.expect(filtered.stats.probed <= filtered.stats.kept);
    return filtered.stats;
}

fn expectDeclined(want: Decline, sql: []const u8) !void {
    var why: ?Decline = null;
    try testing.expectError(error.RebuildDeclined, runText(sql, 64 << 20, false, &why));
    try testing.expectEqual(@as(?Decline, want), why);
}

const union_arms = "with s as (select * from 'probe' where idx < 2 union all select * from 'probe' where idx > 2) ";

test "rebuild query: union arms in order, a computed key, duplicate builds and a NULL group, through KeyProbe" {
    const stats = try expectAnswer(
        "[[30, 27, 3], [20, 14, 2], [null, 19, 2]]",
        .left,
        union_arms ++ "select b.bucket, sum(s.amount), count(*) from s join 'build' b on s.k + 3 = b.k " ++
            "group by b.bucket",
    );
    try testing.expectEqual([2]u64{ 7, 5 }, stats.rows);
    // Seven rows pass the arms' WHERE; the NULL key and the key with no build row never reach the hash probe.
    try testing.expectEqual(@as(u64, 7), stats.kept);
    try testing.expectEqual(@as(u64, 5), stats.probed);
    try testing.expectEqual(@as(u64, 7), stats.pairs);
}

test "rebuild query: the larger filtered side probes wherever FROM puts it, and the select list keeps its order" {
    _ = try expectAnswer(
        "[[4, 4, 4], [2, 9, 2], [1, -3, 4]]",
        .right,
        union_arms ++ "select count(*), s.k, sum(b.idx) from 'build' b join s on s.k + 3 = b.k group by s.k",
    );
}

test "rebuild query: row groups stream in order and a SUM past 64 bits is exact" {
    const stats = try expectAnswer(
        "[[30, 239807672958224299734, 52], [20, 239807672958224299734, 52], [null, 239807672958224299994, 52]]",
        .left,
        "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b on s.k = b.k - 5 group by b.bucket",
    );
    try testing.expectEqual(@as(u64, 5000), stats.kept);
    try testing.expectEqual(@as(u64, 104), stats.probed);
    const none = "select b.bucket, count(*) from 'big' s join 'build' b on s.k = b.k + 500 group by b.bucket";
    _ = try expectAnswer("[]", .left, none);
}

test "rebuild query: a key that overflows in a kept row is the query's error, and a dropped row's is not" {
    var why: ?Decline = null;
    const sql = "select b.bucket, count(*) from 'probe' s join 'build' b on s.k + 3 = b.k group by b.bucket";
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, false, &why));
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, true, &why));
    try testing.expectEqual(@as(?Decline, null), why);
}

fn openFdCount() !usize {
    if (comptime !linux) return 0;
    var dir = try std.Io.Dir.openDirAbsolute(testing.io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(testing.io);
    var iter = dir.iterate();
    var n: usize = 0;
    while (try iter.next(testing.io) != null) n += 1;
    return n;
}

test "rebuild query: the ledger holds the files and refuses cleanly" {
    var why: ?Decline = null;
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b " ++
        "on s.k = b.k - 5 group by b.bucket";
    const fds = try openFdCount();
    // Required metadata, bounded input and decoded state are charged.
    try testing.expectError(error.ExceededMemoryBudget, runText(sql, 40_000, false, &why));
    // Every limit from nothing to enough: a refusal or the answer, never a decline, and nothing left drawn.
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 400_000) : (limit += 997) {
        if (runText(sql, limit, limit % 2 == 0, &why)) |ran| {
            defer testing.allocator.free(ran.text);
            try testing.expect(std.mem.startsWith(u8, ran.text, "[[30, 239807672958224299734, 52], "));
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 40 and refused < 400);
    try testing.expectEqual(fds, try openFdCount());
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try run(testing.allocator, &ledger, try fixtureSql(arena.allocator(), sql), &why);
    defer answer.deinit();
    try testing.expect(ledger.peak.load(.monotonic) > @embedFile("testdata/big.parquet").len);
}

test "rebuild query: what would be answered incorrectly or not at all is declined by name" {
    const tail = " group by b.bucket";
    const from = "from 'probe' s join 'build' b on ";
    try expectDeclined(.arm_layout, "with s as (select * from 'probe' where idx < 2 " ++
        "union all select * from 'probe_swapped') " ++
        "select b.bucket, count(*) from s join 'build' b on s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(b.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(s.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.unknown_column, "select b.bucket, sum(s.nope) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.column_type, "select b.name, count(*) " ++ from ++ "s.k = b.k group by b.name");
    try expectDeclined(.key_type, "select b.bucket, count(*) " ++ from ++ "s.k + 3000000000 = b.k" ++ tail);
}

test "rebuild query: `run` reads the files the SQL names" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    inline for (.{ "probe", "build" }) |name| {
        const fd = try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}.parquet", .{ tmp.path, name }));
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, @embedFile("testdata/" ++ name ++ ".parquet"));
    }
    try tmp.dir.hardLink("probe.parquet", tmp.dir, "alias.parquet", testing.io, .{});
    const sql = try std.fmt.allocPrint(a, "with s as (select * from '{0s}/probe.parquet' where idx < 2 " ++
        "union all select * from '{0s}/alias.parquet' where idx > 2) " ++
        "select b.bucket, sum(s.amount), count(*) from s join '{0s}/build.parquet' b " ++
        "on s.k + 3 = b.k group by b.bucket", .{tmp.path});
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var why: ?Decline = null;
    var answer = try run(testing.allocator, &ledger, sql, &why);
    defer answer.deinit();
    const text = try answer.json(a);
    try testing.expectEqualStrings("[[30, 27, 3], [20, 14, 2], [null, 19, 2]]", text);
    try testing.expectEqual(answer.stats.kept, answer.stats.probed);
    try testing.expectEqual(@as(usize, 2), answer.stats.file_opens);
    try testing.expectEqual(@as(usize, 2), answer.stats.footer_reads);
    try testing.expect(ledger.used.load(.monotonic) > 0);
    var prefix: [12]u8 = undefined;
    var failed = std.Io.Writer.fixed(&prefix);
    try testing.expectError(error.WriteFailed, answer.writeJson(&failed));
    try testing.expect(std.mem.startsWith(u8, text, failed.buffered()));
    try testing.expect(failed.buffered().len > 0);
}

const self_join = "select b.bucket, sum(s.idx), count(*) from 'build' s join 'build' b on s.k=b.k group by b.bucket";

test "rebuild query: two sides of one file share one snapshot" {
    const stats = try expectAnswer("[[30, 6, 3], [20, 2, 2], [null, 1, 1]]", .left, self_join);
    try testing.expectEqual(@as(usize, 1), stats.file_opens);
    try testing.expectEqual(@as(usize, 1), stats.footer_reads);
}

test "rebuild query: a file whose descriptor the process gave back is refused by name, not as changed" {
    if (comptime !linux) return;
    var why: ?Decline = null;
    const fds = try openFdCount();
    // An open takes the lowest free number, and a mapping gives its descriptor back at half the soft limit.
    const next = try local_fs.openRead("src/engine/rebuild/testdata/build.parquet");
    local_fs.close(next);
    const old = try std.posix.getrlimit(.NOFILE);
    var short = old;
    short.cur = @min(old.cur, 2 * @as(u64, @intCast(next)));
    try std.posix.setrlimit(.NOFILE, short);
    const refused = runText(self_join, 64 << 20, false, &why);
    try std.posix.setrlimit(.NOFILE, old);
    try testing.expectError(error.FileDescriptorsShort, refused);
    try testing.expectEqual(@as(?Decline, null), why);
    try testing.expectEqual(fds, try openFdCount());
    // The file never changed: with descriptors to spare the same SQL answers.
    const ran = try runText(self_join, 64 << 20, false, &why);
    defer testing.allocator.free(ran.text);
    try testing.expectEqualStrings("[[30, 6, 3], [20, 2, 2], [null, 1, 1]]", ran.text);
}

test "rebuild query: a group key the answer cannot read is an error from both publishers" {
    var why: ?Decline = null;
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try run(testing.allocator, &ledger, try fixtureSql(arena.allocator(), self_join), &why);
    defer answer.deinit();
    // Cut every key to its presence byte: the first group claims a value that is not there.
    const stride = answer.groups.fixed_stride;
    answer.groups.fixed_stride = 1;
    defer answer.groups.fixed_stride = stride;
    var buf: [64]u8 = undefined;
    var out = std.Io.Writer.fixed(&buf);
    try testing.expectError(error.BadGroupKey, answer.writeJson(&out));
    try testing.expectEqualStrings("[", out.buffered());
    try testing.expectError(error.BadGroupKey, answer.json(testing.allocator));
}

test "rebuild query: a filtered union is the build, compacted in arm order, when the other side is larger" {
    // s keeps probe rows 0, 1 and 7 (keys 7, NULL, 12 after + 3), fewer than build's five, so 'build' probes and
    // its row order is the groups' first-seen order. The dropped rows of s would have matched or overflowed.
    const stats = try expectAnswer(
        "[[30, 3, 1], [null, 19, 1], [20, 3, 1]]",
        .right,
        "with s as (select * from 'probe' where idx < 2 union all select * from 'probe' where idx > 6) " ++
            "select b.bucket, sum(s.amount), count(*) from s join 'build' b on s.k + 3 = b.k group by b.bucket",
    );
    try testing.expectEqual([2]u64{ 3, 5 }, stats.rows);
    try testing.expectEqual(@as(u64, 3), stats.pairs);
}

test "rebuild query: a build of several row groups keeps its row order across them" {
    const want = "[[0, 140527296353519440331200, 30472], [1, 140527296353519440330472, 30472], " ++
        "[2, 140527296353519440329744, 30472], [3, 140527296353519440329016, 30472], " ++
        "[4, 140527296353519440328288, 30472], [5, 140287488680561216027930, 30420], " ++
        "[6, 140287488680561216029750, 30420]]";
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build_two_groups' b on s.k = b.k " ++
        "group by b.bucket";
    const stats = try expectAnswer(want, .left, sql);
    try testing.expectEqual([2]u64{ 5000, 4100 }, stats.rows);
    // Every limit: a refusal or the same answer, with nothing left drawn and the ledger never overdrawn.
    var why: ?Decline = null;
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 1_200_000) : (limit += 29_989) {
        if (runText(sql, limit, limit % 2 == 0, &why)) |ran| {
            defer testing.allocator.free(ran.text);
            try testing.expectEqualStrings(want, ran.text);
        } else |err| {
            try testing.expect(err == error.ExceededMemoryBudget or err == error.JoinBuildExceedsBudget);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 2 and refused < 40);
}
