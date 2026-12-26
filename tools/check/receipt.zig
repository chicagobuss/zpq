//! Stage receipts and the tier verdict. `zpq-check stage` runs one stage under a timeout and leaves its log and a
//! receipt naming the bytes it judged (SHA, tree state, artifacts, inputs); `zpq-check verdict` passes a tier only
//! when every expected stage has a receipt for this SHA from a clean tree, its log is the one the receipt hashed, and
//! its counts show it ran something, failed nothing and skipped nothing it may not.

const std = @import("std");
const oracle_mod = @import("oracle.zig");
const test_skip = @import("zpq").test_skip;

const Allocator = std.mem.Allocator;

pub const Kind = enum { units, cases, contracts, plain };

pub const Counts = struct {
    total: u64 = 0,
    passed: u64 = 0,
    failed: u64 = 0,
    skipped: u64 = 0,
    /// Unit tests that skipped; any one the verdict cannot excuse fails it (fixtures are a tier prerequisite).
    skips: []const Skip = &.{},
    /// Cases that passed against pinned rows rather than an oracle's answer (`PINNED` lines), named in the verdict.
    pinned: []const []const u8 = &.{},
    /// Contracts excused by named need (`contracts: P passed, M skipped by named need, F failed`).
    /// Null when unrecorded; a `.contracts` receipt missing this field is rejected as stale/unknown, never as 0 not run.
    not_run_count: ?u64 = null,
    not_run: []const NotRun = &.{},
};

/// A contract check that did not run because the host lacked its named need (`SKIP <name>: <need>`).
pub const NotRun = struct {
    name: []const u8,
    need: []const u8,
};

/// A unit test that skipped. `need` is the host capability its own `test_skip.skipNeeding` named, as the runner's
/// line printed it; null when the test skipped without naming one, which no host excuses.
pub const Skip = struct {
    name: []const u8,
    need: ?test_skip.Need = null,
    what: []const u8 = "",
};

pub const Artifact = struct { name: []const u8, sha256: []const u8 };

/// CPU features a unit test can need to test anything at all.
pub const CpuFeature = enum {
    /// AVX-512 F, BW, VL, VBMI and VBMI2, with the OS saving ZMM state: vendor/zstd/zpq/huf4x_avx512.c's own check.
    avx512vbmi2,
};

/// Unit tests that skip on a CPU without a feature, by name prefix, declared here rather than by the run or the test.
/// The verdict accepts such a skip only when the receipt records its host lacking the feature, and reports it apart
/// from the passes; the same skip on a host with the feature, or one whose features went unrecorded, fails.
pub const hardware_skips = [_]struct { prefix: []const u8, needs: CpuFeature }{
    .{ .prefix = "core.parquet.compression.test.the AVX-512 Huffman encoder writes ", .needs = .avx512vbmi2 },
    .{
        .prefix = "core.parquet.compression.test.zstd frames are the same bytes with the AVX-512 ",
        .needs = .avx512vbmi2,
    },
};

pub const Header = struct {
    sha: []const u8,
    tree_clean: bool,
    host: []const u8,
    kernel: []const u8,
    /// The host's operating system (`uname`'s sysname). A named need is excused only where this does not meet it;
    /// empty when unrecorded, which excuses none.
    os: []const u8 = "",
    zig: []const u8,
    duckdb_sha256: []const u8,
    artifacts: []const Artifact,
    cases_sha256: []const u8,
    fixtures: []const u8,
    /// The `CpuFeature`s this host lacks, read at run time (a fleet bundle targets a baseline CPU, so `builtin.cpu`
    /// is not the host's); null when unread, which accepts no hardware skip.
    cpu_lacks: ?[]const CpuFeature = null,
};

pub const Receipt = struct {
    version: u32 = 1,
    header: Header,
    stage: []const u8,
    tier: []const u8,
    kind: Kind,
    argv: []const []const u8,
    rc: u8,
    timed_out: bool,
    seconds: f64,
    log_sha256: []const u8,
    counts: Counts,
};

/// What a log says ran. Each kind reads its own runner's last summary line; a log without one ran nothing.
pub fn parseCounts(arena: Allocator, kind: Kind, log: []const u8, rc: u8) !Counts {
    var c: Counts = .{};
    var skips: std.ArrayList(Skip) = .empty;
    var pinned: std.ArrayList([]const u8) = .empty;
    var not_run: std.ArrayList(NotRun) = .empty;
    var lines = std.mem.splitScalar(u8, log, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \r");
        switch (kind) {
            .units => {
                if (test_skip.parseLine(line)) |named| {
                    try skips.append(arena, .{ .name = named.name, .need = named.need, .what = named.what });
                } else if (std.mem.endsWith(u8, line, "...SKIP")) {
                    const space = std.mem.indexOfScalar(u8, line, ' ') orelse continue;
                    try skips.append(arena, .{ .name = line[space + 1 .. line.len - "...SKIP".len] });
                } else if (scan(line, "All ", " tests passed.")) |n| {
                    c = .{ .total = n, .passed = n };
                } else if (std.mem.endsWith(u8, line, " failed.") and std.mem.indexOf(u8, line, " skipped; ") != null) {
                    var it = std.mem.tokenizeAny(u8, line, " ;.");
                    const p = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                    _ = it.next();
                    const s = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                    _ = it.next();
                    const f = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                    c = .{ .total = p + s + f, .passed = p, .skipped = s, .failed = f };
                }
            },
            .cases => if (std.mem.startsWith(u8, line, "PINNED ")) {
                try pinned.append(arena, line["PINNED ".len .. std.mem.indexOf(u8, line, ": ") orelse line.len]);
            } else if (std.mem.startsWith(u8, line, "check: ") and std.mem.endsWith(u8, line, " checks match")) {
                const body = line["check: ".len .. line.len - " checks match".len];
                const slash = std.mem.indexOfScalar(u8, body, '/') orelse continue;
                const m = try std.fmt.parseInt(u64, body[0..slash], 10);
                const t = try std.fmt.parseInt(u64, body[slash + 1 ..], 10);
                c = .{ .total = t, .passed = m, .failed = t -| m };
            },
            .contracts => if (std.mem.startsWith(u8, line, "SKIP ")) {
                const body = line["SKIP ".len..];
                const colon = std.mem.indexOf(u8, body, ": ") orelse continue;
                try not_run.append(arena, .{ .name = body[0..colon], .need = body[colon + 2 ..] });
            } else if (std.mem.startsWith(u8, line, "contracts: ")) {
                var it = std.mem.tokenizeAny(u8, line["contracts: ".len..], " ,");
                const p = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                _ = it.next();
                const s = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                for (0..4) |_| _ = it.next();
                const f = try std.fmt.parseInt(u64, it.next() orelse continue, 10);
                // Contracts skip only by a named need (tools/check/contracts.py); record them as not run, not unit skips.
                c = .{ .total = p + f, .passed = p, .failed = f, .not_run_count = s };
            },
            .plain => {},
        }
    }
    if (kind == .plain) c = .{ .total = 1, .passed = @intFromBool(rc == 0), .failed = @intFromBool(rc != 0) };
    c.skips = skips.items;
    c.pinned = pinned.items;
    c.not_run = not_run.items;
    return c;
}

fn scan(line: []const u8, prefix: []const u8, suffix: []const u8) ?u64 {
    if (!std.mem.startsWith(u8, line, prefix) or !std.mem.endsWith(u8, line, suffix)) return null;
    return std.fmt.parseInt(u64, line[prefix.len .. line.len - suffix.len], 10) catch null;
}

/// Null when the receipt is evidence of a pass for `sha`, else why not. A receipt is never trusted on its own word:
/// the log must still hash to what it recorded, and the counts are judged again here.
pub fn judge(arena: Allocator, io: std.Io, dir: []const u8, name: []const u8, sha: []const u8) !?[]const u8 {
    return (try assess(arena, io, dir, name, sha)).why;
}

/// `why` as `judge`; `note` names a pass's hardware and platform skips, which a tier reports apart from its passes;
/// `not_run` names contract checks excused by named need (including "0 not run" when all ran); `pinned` the cases it
/// checked against pinned rows, which ran and are no skips.
pub const Assessment = struct {
    why: ?[]const u8 = null,
    note: ?[]const u8 = null,
    not_run: ?[]const u8 = null,
    not_run_count: ?u64 = null,
    pinned: ?[]const u8 = null,
};

pub fn assess(arena: Allocator, io: std.Io, dir: []const u8, name: []const u8, sha: []const u8) !Assessment {
    const path = try std.fmt.allocPrint(arena, "{s}/{s}.json", .{ dir, name });
    const text = std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(16 << 20)) catch return .{ .why = "no receipt" };
    const r = std.json.parseFromSliceLeaky(Receipt, arena, text, .{ .ignore_unknown_fields = true }) catch
        return .{ .why = "unreadable receipt" };
    if (r.version != 1) return .{ .why = "unknown receipt version" };
    if (!std.mem.eql(u8, r.stage, name)) return .{ .why = "receipt for another stage" };
    if (!std.mem.eql(u8, r.header.sha, sha)) return .{ .why = try std.fmt.allocPrint(arena, "receipt is for {s}", .{r.header.sha}) };
    if (!r.header.tree_clean) return .{ .why = "unofficial: run from a dirty tree" };
    const log_path = try std.fmt.allocPrint(arena, "{s}/{s}.log", .{ dir, name });
    const log_sha = oracle_mod.fileSha(arena, io, log_path) catch return .{ .why = "no log" };
    if (!std.mem.eql(u8, &log_sha, r.log_sha256)) return .{ .why = "log differs from the one the receipt hashed" };
    if (r.timed_out) return .{ .why = try std.fmt.allocPrint(arena, "timed out after {d:.0}s", .{r.seconds}) };
    if (r.rc != 0) return .{ .why = try std.fmt.allocPrint(arena, "exit {d}", .{r.rc}) };
    const c = r.counts;
    if (c.total == 0) return .{ .why = "ran nothing" };
    if (c.failed != 0 or c.passed + c.skipped != c.total) return .{ .why = try std.fmt.allocPrint(arena, "{d} of {d} failed", .{ c.total - c.passed, c.total }) };
    if (c.skipped != c.skips.len) return .{ .why = try std.fmt.allocPrint(arena, "{d} skipped, {d} by name", .{ c.skipped, c.skips.len }) };
    var not_run_text: ?[]const u8 = null;
    var not_run_count: ?u64 = null;
    if (r.kind == .contracts) {
        const nr = c.not_run_count orelse
            return .{ .why = "stale receipt: not_run_count missing (not-run contracts unknown)" };
        if (nr != c.not_run.len)
            return .{ .why = try std.fmt.allocPrint(arena, "{d} not run, {d} named in receipt", .{ nr, c.not_run.len }) };
        not_run_count = nr;
        if (nr == 0) {
            not_run_text = "0 not run";
        } else {
            var nr_buf: std.ArrayList(u8) = .empty;
            try nr_buf.print(arena, "{d} not run: ", .{nr});
            for (c.not_run, 0..) |item, idx| {
                if (idx != 0) try nr_buf.appendSlice(arena, "; ");
                try nr_buf.print(arena, "{s} ({s})", .{ item.name, item.need });
            }
            not_run_text = nr_buf.items;
        }
    }
    var by_hardware: usize = 0;
    var lacking = std.EnumSet(CpuFeature).empty;
    var by_os: usize = 0;
    var unmet = std.EnumSet(test_skip.Need).empty;
    for (c.skips) |skip| {
        // Hardware first, by name: a skip on a host that has the feature is never excused.
        if (for (hardware_skips) |h| {
            if (std.mem.startsWith(u8, skip.name, h.prefix)) break h.needs;
        } else null) |need| {
            const lacks = r.header.cpu_lacks orelse
                return .{ .why = try std.fmt.allocPrint(arena, "{s} skipped; the host's CPU is unrecorded", .{skip.name}) };
            if (std.mem.indexOfScalar(CpuFeature, lacks, need) == null)
                return .{ .why = try std.fmt.allocPrint(arena, "{s} skipped on a host with {t}", .{ skip.name, need }) };
            by_hardware += 1;
            lacking.insert(need);
            continue;
        }
        // Every other skip excuses itself by the need it named, and only where the recorded host does not meet it.
        const named = skip.need orelse return .{ .why = try std.fmt.allocPrint(arena, "{d} skipped (first with no named need: {s})", .{
            c.skipped, skip.name,
        }) };
        if (r.header.os.len == 0)
            return .{ .why = try std.fmt.allocPrint(arena, "{s} skipped for {t}; the host's OS is unrecorded", .{ skip.name, named }) };
        if (named.metBy(r.header.os))
            return .{ .why = try std.fmt.allocPrint(arena, "{s} skipped for {t} ({s}) on a {s} host", .{ skip.name, named, skip.what, r.header.os }) };
        by_os += 1;
        unmet.insert(named);
    }
    const pinned = if (c.pinned.len == 0) null else try std.mem.join(arena, ", ", c.pinned);
    if (by_hardware == 0 and by_os == 0) return .{
        .not_run = not_run_text,
        .not_run_count = not_run_count,
        .pinned = pinned,
    };
    var note: std.ArrayList(u8) = .empty;
    if (by_hardware != 0) {
        try note.print(arena, "{d} skipped on {s}, which lacks", .{ by_hardware, r.header.host });
        var it = lacking.iterator();
        while (it.next()) |f| try note.print(arena, " {t}", .{f});
    }
    if (by_os != 0) {
        if (note.items.len != 0) try note.appendSlice(arena, "; ");
        try note.print(arena, "{d} skipped on {s} ({s}), which lacks", .{ by_os, r.header.host, r.header.os });
        var it = unmet.iterator();
        while (it.next()) |n| try note.print(arena, " {t}", .{n});
    }
    return .{ .note = note.items, .not_run = not_run_text, .not_run_count = not_run_count, .pinned = pinned };
}

fn formatVerdict(arena: Allocator, io: std.Io, dir: []const u8, expect: []const u8, want: []const u8) !struct { rc: u8, text: []const u8 } {
    var out: std.ArrayList(u8) = .empty;
    var failed: usize = 0;
    var noted: usize = 0;
    var has_not_run = false;
    var not_run_total: u64 = 0;
    var n: usize = 0;
    var it = std.mem.tokenizeScalar(u8, expect, ',');
    while (it.next()) |name| : (n += 1) {
        const v = try assess(arena, io, dir, name, want);
        if (v.why) |why| {
            failed += 1;
            try out.print(arena, "FAIL {s}: {s}\n", .{ name, why });
        } else if (v.not_run) |nr_text| {
            has_not_run = true;
            not_run_total += v.not_run_count orelse 0;
            try out.print(arena, "PASS {s} ({s})\n", .{ name, nr_text });
        } else if (v.note) |note| {
            noted += 1;
            try out.print(arena, "PASS {s} (skips: {s})\n", .{ name, note });
        } else try out.print(arena, "PASS {s}\n", .{name});
        if (v.why == null) if (v.pinned) |cases| try out.print(arena, "     {s} pinned: {s}\n", .{ name, cases });
    }
    const hw = if (noted == 0) "" else try std.fmt.allocPrint(arena, ", {d} with named skips", .{noted});
    const nr = if (!has_not_run) "" else try std.fmt.allocPrint(arena, ", {d} not run", .{not_run_total});
    const result = if (failed == 0 and n != 0) "pass" else "fail";
    try out.print(arena, "verdict: {s} ({d} stages, {d} failed{s}{s}) for {s}\n", .{ result, n, failed, hw, nr, want });
    return .{ .rc = if (failed == 0 and n != 0) 0 else 1, .text = out.items };
}

/// `zpq-check verdict --dir DIR --expect a,b,c [--sha SHA]`: every expected stage judged; exit 1 on any failure.
pub fn verdictMain(arena: Allocator, io: std.Io, args: []const []const u8) !u8 {
    var dir: ?[]const u8 = null;
    var expect: ?[]const u8 = null;
    var sha: ?[]const u8 = null;
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        if (i + 1 >= args.len) return error.BadArgs;
        i += 1;
        if (std.mem.eql(u8, a, "--dir")) dir = args[i] else if (std.mem.eql(u8, a, "--expect")) expect = args[i] else if (std.mem.eql(u8, a, "--sha")) sha = args[i] else return error.BadArgs;
    }
    const want = sha orelse (try gitHead(arena, io)) orelse return error.NoSha;
    const res = try formatVerdict(arena, io, dir orelse return error.BadArgs, expect orelse return error.BadArgs, want);
    std.debug.print("{s}", .{res.text});
    return res.rc;
}

/// `zpq-check stage --name N --dir D --kind K [--tier T] [--timeout S] [--sha S] [--zig PATH]
/// [--artifact NAME=PATH]... -- ARGV...`: runs
/// ARGV in its own process group under `timeout`, writes D/N.log and D/N.json, and exits 0 whatever the stage did
/// (the verdict judges it), so one failing stage never hides the rest of the tier.
pub fn stageMain(arena: Allocator, io: std.Io, gpa: Allocator, args: []const []const u8) !u8 {
    var name: ?[]const u8 = null;
    var dir: ?[]const u8 = null;
    var kind: Kind = .plain;
    var tier: []const u8 = "";
    var timeout_s: u32 = 3600;
    var duckdb: []const u8 = "";
    var zig: []const u8 = "zig";
    var vouched: ?[]const u8 = null;
    var artifacts: std.ArrayList(Artifact) = .empty;
    var i: usize = 0;
    while (i < args.len and !std.mem.eql(u8, args[i], "--")) : (i += 2) {
        if (i + 1 >= args.len) return error.BadArgs;
        const a = args[i];
        const v = args[i + 1];
        if (std.mem.eql(u8, a, "--name")) {
            name = v;
        } else if (std.mem.eql(u8, a, "--dir")) {
            dir = v;
        } else if (std.mem.eql(u8, a, "--kind")) {
            kind = std.meta.stringToEnum(Kind, v) orelse return error.BadArgs;
        } else if (std.mem.eql(u8, a, "--tier")) {
            tier = v;
        } else if (std.mem.eql(u8, a, "--timeout")) {
            timeout_s = try std.fmt.parseInt(u32, v, 10);
        } else if (std.mem.eql(u8, a, "--duckdb")) {
            duckdb = v;
        } else if (std.mem.eql(u8, a, "--zig")) {
            zig = v;
        } else if (std.mem.eql(u8, a, "--sha")) {
            vouched = v;
        } else if (std.mem.eql(u8, a, "--artifact")) {
            const eq = std.mem.indexOfScalar(u8, v, '=') orelse return error.BadArgs;
            const h = oracle_mod.fileSha(gpa, io, v[eq + 1 ..]) catch return error.MissingArtifact;
            try artifacts.append(arena, .{ .name = v[0..eq], .sha256 = try arena.dupe(u8, &h) });
        } else return error.BadArgs;
    }
    if (i >= args.len) return error.BadArgs;
    const argv = args[i + 1 ..];
    const stage_name = name orelse return error.BadArgs;
    const out_dir = dir orelse return error.BadArgs;
    try std.Io.Dir.cwd().createDirPath(io, out_dir);

    const started = std.Io.Clock.awake.now(io);
    const out = try oracle_mod.captureTimed(gpa, io, argv, null, timeout_s);
    defer gpa.free(out.stdout);
    defer gpa.free(out.stderr);
    const ns: i64 = @intCast(started.untilNow(io, .awake).toNanoseconds());
    const seconds = @as(f64, @floatFromInt(ns)) / 1e9;
    const log = try std.mem.concat(arena, u8, &.{ out.stdout, out.stderr });
    // The stage was killed at its deadline (`oracle.captureTimed` reports that as exit 124, the code coreutils
    // `timeout` uses).
    const timed_out = !out.signaled and out.code == oracle_mod.timed_out_code;
    const log_path = try std.fmt.allocPrint(arena, "{s}/{s}.log", .{ out_dir, stage_name });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = log_path, .data = log });

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(log, &digest, .{});
    var head = try header(arena, io, gpa, duckdb, artifacts.items, zig);
    // A fleet host runs a bundle built and shipped from a clean tree at this SHA (tools/check/fleet.sh); it has no git.
    if (vouched) |v| {
        head.sha = v;
        head.tree_clean = true;
    }
    const receipt: Receipt = .{
        .header = head,
        .stage = stage_name,
        .tier = tier,
        .kind = kind,
        .argv = argv,
        .rc = if (out.signaled) 255 else out.code,
        .timed_out = timed_out,
        .seconds = seconds,
        .log_sha256 = &std.fmt.bytesToHex(digest, .lower),
        .counts = try parseCounts(arena, kind, log, out.code),
    };
    const json_path = try std.fmt.allocPrint(arena, "{s}/{s}.json", .{ out_dir, stage_name });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = json_path, .data = try std.json.Stringify.valueAlloc(arena, receipt, .{ .whitespace = .indent_2 }) });
    const v = try assess(arena, io, out_dir, stage_name, receipt.header.sha);
    const verdict = v.why;
    std.debug.print("{s}: {s} ({d:.0}s; {s})\n", .{
        stage_name, if (verdict == null) "pass" else "FAIL", seconds, verdict orelse v.not_run orelse v.note orelse "ok",
    });
    if (verdict != null) {
        std.debug.print("{s}\n", .{log[log.len -| 3000..]});
        // The failing test is wherever the runner printed it, often far above the log's tail.
        if (failedTests(arena, log) catch null) |names| std.debug.print("{s}", .{names});
    }
    return 0;
}

/// One `failed: <test>` line per test the runner marked FAIL. Off a terminal it prints `N/M name...` before the
/// test and `FAIL (Error)` after it, with the test's own prints on the name's line. On a terminal the name is on
/// the `...FAIL` line.
fn failedTests(arena: Allocator, log: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var pending: []const u8 = "";
    var lines = std.mem.splitScalar(u8, log, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \r");
        if (std.mem.eql(u8, line, "OK") or std.mem.endsWith(u8, line, "...OK") or std.mem.endsWith(u8, line, "...SKIP")) {
            pending = "";
        } else if (std.mem.startsWith(u8, line, "FAIL (")) {
            if (pending.len > 0) try out.print(arena, "failed: {s}\n", .{pending});
            pending = "";
        } else if (runnerName(line, "...FAIL")) |name| {
            try out.print(arena, "failed: {s}\n", .{name});
            pending = "";
        } else if (runnerName(line, "...")) |name| pending = name;
    }
    return out.items;
}

/// The test name on an `N/M name<mark>` line, before the first `mark`.
fn runnerName(line: []const u8, mark: []const u8) ?[]const u8 {
    var i: usize = 0;
    if (line.len == 0 or line[0] < '0' or line[0] > '9') return null;
    while (i < line.len and line[i] >= '0' and line[i] <= '9') i += 1;
    if (i == 0 or i >= line.len or line[i] != '/') return null;
    i += 1;
    const n = i;
    while (i < line.len and line[i] >= '0' and line[i] <= '9') i += 1;
    if (i == n or i >= line.len or line[i] != ' ') return null;
    const body = line[i + 1 ..];
    const at = std.mem.indexOf(u8, body, mark) orelse return null;
    return if (at == 0) null else body[0..at];
}

/// Null when OTHER's answers are REF's, case for case; else what differs. An empty manifest proves nothing.
pub fn manifestDiff(arena: Allocator, ref: []const u8, other: []const u8) !?[]const u8 {
    var want = std.StringHashMap([]const u8).init(arena);
    var lines = std.mem.tokenizeScalar(u8, ref, '\n');
    while (lines.next()) |line| {
        const tab = std.mem.indexOfScalar(u8, line, '\t') orelse return "malformed reference manifest";
        try want.put(line[0..tab], line[tab + 1 ..]);
    }
    if (want.count() == 0) return "empty reference manifest";
    var seen: usize = 0;
    var diffs: std.ArrayList(u8) = .empty;
    lines = std.mem.tokenizeScalar(u8, other, '\n');
    while (lines.next()) |line| {
        const tab = std.mem.indexOfScalar(u8, line, '\t') orelse return "malformed manifest";
        const id = line[0..tab];
        if (want.get(id)) |sha| {
            seen += 1;
            if (!std.mem.eql(u8, sha, line[tab + 1 ..])) try diffs.print(arena, "{s} differs; ", .{id});
        } else try diffs.print(arena, "{s} not in the reference; ", .{id});
    }
    if (seen != want.count()) try diffs.print(arena, "{d} reference cases missing", .{want.count() - seen});
    return if (diffs.items.len == 0) null else diffs.items;
}

pub fn manifestDiffMain(arena: Allocator, io: std.Io, args: []const []const u8) !u8 {
    if (args.len != 2) return error.BadArgs;
    const ref = try std.Io.Dir.cwd().readFileAlloc(io, args[0], arena, .limited(64 << 20));
    const other = try std.Io.Dir.cwd().readFileAlloc(io, args[1], arena, .limited(64 << 20));
    if (try manifestDiff(arena, ref, other)) |why| {
        std.debug.print("manifest-diff: {s}\n", .{why[0..@min(why.len, 4000)]});
        return 1;
    }
    std.debug.print("manifest-diff: identical answers\n", .{});
    return 0;
}

fn run(arena: Allocator, io: std.Io, argv: []const []const u8) ?[]const u8 {
    const out = oracle_mod.capture(arena, io, argv) catch return null;
    if (out.code != 0) return null;
    return std.mem.trim(u8, out.stdout, " \n");
}

fn gitHead(arena: Allocator, io: std.Io) !?[]const u8 {
    return run(arena, io, &.{ "git", "rev-parse", "HEAD" });
}

/// Who ran what: the revision and whether the tree matched it, the host, the compiler, the oracle, every artifact
/// named on the command line, the case files and goldens, and the fixtures (corpus pin, generated files).
fn header(arena: Allocator, io: std.Io, gpa: Allocator, duckdb: []const u8, artifacts: []const Artifact, zig: []const u8) !Header {
    const uts = std.posix.uname();
    const dirty = run(arena, io, &.{ "git", "status", "--porcelain", "--untracked-files=no" });
    const duck = if (duckdb.len != 0) oracle_mod.fileSha(gpa, io, duckdb) catch null else null;
    return .{
        .sha = (try gitHead(arena, io)) orelse "unknown",
        .tree_clean = if (dirty) |d| d.len == 0 else false,
        .host = try arena.dupe(u8, std.mem.sliceTo(&uts.nodename, 0)),
        .kernel = try arena.dupe(u8, std.mem.sliceTo(&uts.release, 0)),
        .os = try arena.dupe(u8, std.mem.sliceTo(&uts.sysname, 0)),
        .zig = run(arena, io, &.{ zig, "version" }) orelse "none",
        .duckdb_sha256 = if (duck) |d| try arena.dupe(u8, &d) else "none",
        .artifacts = artifacts,
        .cases_sha256 = run(arena, io, &.{ "git", "rev-parse", "HEAD:tools/check" }) orelse "unknown",
        .fixtures = try std.fmt.allocPrint(arena, "parquet-testing {s}; {s}", .{
            run(arena, io, &.{ "git", "-C", "data/parquet-testing", "rev-parse", "HEAD" }) orelse "absent",
            // `name=bytes ` per file through `wc -c`: the GNU-only `ls` option this replaced printed nothing on macOS.
            run(arena, io, &.{ "sh", "-c", "cd data && for f in *.parquet; do [ -e \"$f\" ] || continue; " ++
                "printf '%s=%s ' \"$f\" \"$(wc -c < \"$f\" | tr -d ' ')\"; done 2>/dev/null" }) orelse "",
        }),
        .cpu_lacks = cpuLacks(arena, io),
    };
}

fn cpuLacks(arena: Allocator, io: std.Io) ?[]const CpuFeature {
    const host = std.zig.system.resolveTargetQuery(io, .{}) catch return null;
    var lacks: std.ArrayList(CpuFeature) = .empty;
    for (std.enums.values(CpuFeature)) |f| if (!cpuHas(host.cpu, f)) lacks.append(arena, f) catch return null;
    return lacks.items;
}

fn cpuHas(cpu: std.Target.Cpu, f: CpuFeature) bool {
    return switch (f) {
        .avx512vbmi2 => cpu.arch == .x86_64 and std.Target.x86.featureSetHasAll(cpu.features, .{
            .avx512f, .avx512bw, .avx512vl, .avx512vbmi, .avx512vbmi2,
        }),
    };
}

test "a receipt stamps the compiler it is given, not the one PATH names" {
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    // `/bin/echo version` stands in for a compiler whose version differs from PATH's `zig`.
    const h = try header(state.allocator(), testing.io, testing.allocator, "", &.{}, "/bin/echo");
    try testing.expectEqualStrings("version", h.zig);
}

// ---- fail-open: missing, stale, wrong-SHA, dirty, altered, empty or skipping evidence never passes

const testing = std.testing;

fn writeReceipt(io: std.Io, a: Allocator, dir: []const u8, r: Receipt, log: []const u8) !void {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(log, &digest, .{});
    var with_log = r;
    with_log.log_sha256 = &std.fmt.bytesToHex(digest, .lower);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}/{s}.log", .{ dir, r.stage }), .data = log });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}/{s}.json", .{ dir, r.stage }), .data = try std.json.Stringify.valueAlloc(a, with_log, .{}) });
}

test "a receipt passes only as evidence of a clean, complete, skip-free run of this SHA" {
    const io = testing.io;
    var tmp = @import("zpq").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const sha = "1111111111111111111111111111111111111111";
    const good: Receipt = .{
        .header = .{ .sha = sha, .tree_clean = true, .host = "h", .kernel = "k", .zig = "z", .duckdb_sha256 = "d", .artifacts = &.{}, .cases_sha256 = "c", .fixtures = "f" },
        .stage = "s",
        .tier = "commit",
        .kind = .units,
        .argv = &.{"x"},
        .rc = 0,
        .timed_out = false,
        .seconds = 1,
        .log_sha256 = "",
        .counts = .{ .total = 3, .passed = 3 },
    };
    try writeReceipt(io, a, dir, good, "All 3 tests passed.\n");
    try testing.expect(try judge(a, io, dir, "s", sha) == null);
    try testing.expect(try judge(a, io, dir, "missing", sha) != null);
    try testing.expect(try judge(a, io, dir, "s", "2222222222222222222222222222222222222222") != null);

    var bad = [_]Receipt{ good, good, good, good, good, good, good };
    bad[0].header.tree_clean = false;
    bad[1].counts = .{};
    bad[2].counts = .{ .total = 3, .passed = 2, .failed = 1 };
    bad[3].counts = .{ .total = 3, .passed = 2, .skipped = 1 };
    bad[4].timed_out = true;
    bad[5].rc = 1;
    bad[6].counts = .{ .total = 3, .passed = 3, .skips = &.{.{ .name = "needs data/x.parquet" }} };
    for (bad) |r| {
        try writeReceipt(io, a, dir, r, "All 3 tests passed.\n");
        try testing.expect(try judge(a, io, dir, "s", sha) != null);
    }
    // A skip passes only by the need its own test named, and only where the receipt's host lacks it.
    const epoll: Skip = .{ .name = "io.epoll.test.ready", .need = .linux, .what = "epoll" };
    var mac = good;
    mac.header.os = "Darwin";
    mac.counts = .{ .total = 3, .passed = 2, .skipped = 1, .skips = &.{epoll} };
    try writeReceipt(io, a, dir, mac, "All 3 tests passed.\n");
    const platform = try assess(a, io, dir, "s", sha);
    try testing.expect(platform.why == null);
    try testing.expectEqualStrings("1 skipped on h (Darwin), which lacks linux", platform.note.?);
    mac.header.os = "Linux"; // the same skip from a host that has what the test needed
    try writeReceipt(io, a, dir, mac, "All 3 tests passed.\n");
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    mac.header.os = ""; // a host that never said what it is
    try writeReceipt(io, a, dir, mac, "All 3 tests passed.\n");
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    mac.header.os = "Darwin"; // beside a skip with no named need, which no host excuses
    mac.counts = .{ .total = 3, .passed = 1, .skipped = 2, .skips = &.{ epoll, .{ .name = "core.test.needs data/x.parquet" } } };
    try writeReceipt(io, a, dir, mac, "All 3 tests passed.\n");
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    // A hardware skip passes, reported, only where the receipt records the host lacking the feature it needs.
    const huf = hardware_skips[0].prefix ++ "zstd's bytes";
    var hw = good;
    hw.counts = .{ .total = 3, .passed = 2, .skipped = 1, .skips = &.{.{ .name = huf }} };
    hw.header.cpu_lacks = &.{.avx512vbmi2};
    try writeReceipt(io, a, dir, hw, "All 3 tests passed.\n");
    const noted = try assess(a, io, dir, "s", sha);
    try testing.expect(noted.why == null);
    try testing.expectEqualStrings("1 skipped on h, which lacks avx512vbmi2", noted.note.?);
    try testing.expect((try assess(a, io, dir, "s", sha)).note != null);
    for ([_]?[]const CpuFeature{ &.{}, null }) |lacks| {
        hw.header.cpu_lacks = lacks;
        hw.header.os = "Darwin"; // a platform's own lack does not excuse a hardware skip on a capable CPU
        try writeReceipt(io, a, dir, hw, "All 3 tests passed.\n");
        try testing.expect(try judge(a, io, dir, "s", sha) != null);
    }
    hw.header.cpu_lacks = &.{.avx512vbmi2};
    hw.counts.skips = &.{.{ .name = "core.parquet.compression.test.needs data/x.parquet" }};
    try writeReceipt(io, a, dir, hw, "All 3 tests passed.\n");
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    try testing.expect((try assess(a, io, dir, "s", sha)).note == null);
    // A log altered after its receipt was written, or no log at all, is not the evidence the receipt names.
    try writeReceipt(io, a, dir, good, "All 3 tests passed.\n");
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}/s.log", .{dir}), .data = "All 4 tests passed.\n" });
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    try std.Io.Dir.cwd().deleteFile(io, try std.fmt.allocPrint(a, "{s}/s.log", .{dir}));
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}/s.json", .{dir}), .data = "{\"version\": 1" });
    try testing.expect(try judge(a, io, dir, "s", sha) != null);
}

test "a macOS unit run passes by the needs its tests named, and the same log fails on Linux" {
    const io = testing.io;
    var tmp = @import("zpq").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const sha = "1111111111111111111111111111111111111111";
    // The lines Zig's runner prints when it is not on a terminal: a test's number and name, what the test printed, then
    // OK or SKIP. These skips come from `test_skip.skipNeeding`, so the marker is the helper's own text.
    const mac_log = "1/6 core.filter.test.contains...OK\n" ++
        "2/6 io.epoll.test.timer fires within deadline..." ++ comptime test_skip.mark(.linux, "epoll") ++ "SKIP\n" ++
        "3/6 core.memory.test.advises..." ++ test_skip.mark(.linux, "madvise") ++ "SKIP\n" ++
        "4/6 core.memory.test.remap..." ++ test_skip.mark(.linux, "mremap page growth") ++ "SKIP\n" ++
        "5/6 local_fs.test.reads a file...OK\n6/6 lambda.runtime.test.regression..." ++
        test_skip.mark(.linux, "Linux socket syscalls") ++ "SKIP\n2 passed; 4 skipped; 0 failed.\n";
    var rec: Receipt = .{
        .header = .{ .sha = sha, .tree_clean = true, .host = "mac1", .kernel = "24.1.0", .os = "Darwin", .zig = "z", .duckdb_sha256 = "d", .artifacts = &.{}, .cases_sha256 = "c", .fixtures = "f" },
        .stage = "units-core",
        .tier = "full",
        .kind = .units,
        .argv = &.{"zpq-test"},
        .rc = 0,
        .timed_out = false,
        .seconds = 1,
        .log_sha256 = "",
        .counts = try parseCounts(a, .units, mac_log, 0),
    };
    try testing.expectEqual(@as(usize, 4), rec.counts.skips.len);
    try writeReceipt(io, a, dir, rec, mac_log);
    const mac = try assess(a, io, dir, "units-core", sha);
    try testing.expect(mac.why == null);
    try testing.expectEqualStrings("4 skipped on mac1 (Darwin), which lacks linux", mac.note.?);
    // The log read back from the receipt is the same, so the verdict also holds through a JSON round trip.
    rec.header.os = "Linux";
    rec.header.host = "linux1";
    try writeReceipt(io, a, dir, rec, mac_log);
    const lin = try assess(a, io, dir, "units-core", sha);
    try testing.expect(lin.why != null);
    try testing.expect(std.mem.indexOf(u8, lin.why.?, "on a Linux host") != null);
    // One skip beside them that named nothing fails the macOS run too.
    rec.header.os = "Darwin";
    const log2 = mac_log ++ "7/7 core.parquet.test.fixture...SKIP\n2 passed; 5 skipped; 0 failed.\n";
    rec.counts = try parseCounts(a, .units, log2, 0);
    try writeReceipt(io, a, dir, rec, log2);
    const bad = try assess(a, io, dir, "units-core", sha);
    try testing.expect(bad.why != null);
    try testing.expect(std.mem.indexOf(u8, bad.why.?, "no named need") != null);
}

test "a failed stage names each test the runner marked FAIL, including one whose print shares the name's line" {
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const log =
        "1/3 a...OK\n" ++
        "2/3 frontend_join_tests.test.sql_open: a four-table S3 join...sql_open four-table round 0: 4 connections\n" ++
        "expected 0, found 1\n" ++
        "FAIL (TestExpectedEqual)\n" ++
        "trace.zig:1:1: 0x1 in run\n" ++
        "3/4 later...OK\n" ++
        "4/4 other.test...FAIL (TestUnexpectedResult)\n" ++
        "2 passed; 0 skipped; 2 failed.\n";
    const names = try failedTests(a, log);
    try testing.expectEqualStrings(
        "failed: frontend_join_tests.test.sql_open: a four-table S3 join\nfailed: other.test\n",
        names,
    );
    try testing.expectEqualStrings("", try failedTests(a, "1/1 a...OK\nAll 1 tests passed.\n"));
}

test "counts come from each runner's own summary, and a log without one ran nothing" {
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const units = try parseCounts(a, .units, "1/3 a...OK\n2/3 b...SKIP\n3/3 c...OK\n2 passed; 1 skipped; 0 failed.\n", 0);
    try testing.expectEqual(@as(u64, 3), units.total);
    try testing.expectEqual(@as(u64, 1), units.skipped);
    try testing.expectEqualStrings("b", units.skips[0].name);
    try testing.expect(units.skips[0].need == null);
    // A skip that named its need keeps it; a need this build does not know is a skip with no reason.
    const named = try parseCounts(a, .units, "1/3 a...OK\n2/3 io.epoll.test.t...[skip needs linux: epoll] SKIP\n" ++
        "3/3 c...[skip needs windows: wsa] SKIP\n2 passed; 2 skipped; 0 failed.\n", 0);
    try testing.expectEqual(@as(usize, 1), named.skips.len);
    try testing.expectEqualStrings("io.epoll.test.t", named.skips[0].name);
    try testing.expectEqual(test_skip.Need.linux, named.skips[0].need.?);
    try testing.expectEqualStrings("epoll", named.skips[0].what);
    try testing.expectEqual(@as(u64, 5), (try parseCounts(a, .units, "All 5 tests passed.\n", 0)).passed);
    const cases = try parseCounts(a, .cases, "check: 41/42 checks match\n", 1);
    try testing.expectEqual(@as(u64, 1), cases.failed);
    // A case checked against pinned rows ran: it counts as a pass, by name, never as a skip.
    const pinned = try parseCounts(a, .cases, "PINNED f:x: rows\ncheck: 5/5 checks match\n", 0);
    try testing.expectEqual(@as(u64, 5), pinned.passed);
    try testing.expectEqual(@as(u64, 0), pinned.skipped);
    try testing.expectEqualStrings("f:x", pinned.pinned[0]);
    const contracts = try parseCounts(a, .contracts, "contracts: 13 passed, 3 skipped by named need, 0 failed\n", 0);
    try testing.expectEqual(@as(u64, 13), contracts.total);
    try testing.expectEqual(@as(u64, 0), (try parseCounts(a, .cases, "zpq-check: crashed\n", 134)).total);
    try testing.expectEqual(@as(u64, 1), (try parseCounts(a, .plain, "", 1)).failed);
}

test "hosts agree only on the same answers to every reference case" {
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const ref = "a\t11\nb\t22\n";
    try testing.expect(try manifestDiff(a, ref, "b\t22\na\t11\n") == null);
    try testing.expect(try manifestDiff(a, ref, "a\t11\nb\t23\n") != null);
    try testing.expect(try manifestDiff(a, ref, "a\t11\n") != null);
    try testing.expect(try manifestDiff(a, ref, "a\t11\nb\t22\nc\t33\n") != null);
    try testing.expect(try manifestDiff(a, "", "") != null);
    try testing.expect(try manifestDiff(a, ref, "") != null);
}

test "contracts receipts report not-run checks with names and needs, show 0 not run, and reject old receipts missing the field" {
    const io = testing.io;
    var tmp = @import("zpq").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var state = std.heap.ArenaAllocator.init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const sha = "1111111111111111111111111111111111111111";

    var rec: Receipt = .{
        .header = .{
            .sha = sha,
            .tree_clean = true,
            .host = "h",
            .kernel = "k",
            .os = "Linux",
            .zig = "0.17.1",
            .duckdb_sha256 = "d",
            .artifacts = &.{},
            .cases_sha256 = "c",
            .fixtures = "f",
        },
        .stage = "contracts",
        .tier = "full",
        .kind = .contracts,
        .argv = &.{"contracts.py"},
        .rc = 0,
        .timed_out = false,
        .seconds = 2.5,
        .log_sha256 = "",
        .counts = .{},
    };

    // Case 1: four contracts excused by named need -> passes, names all four + needs on stage and summary.
    const log_four =
        "PASS refused_queries_keep_the_earlier_target\n" ++
        "SKIP a_full_filesystem_keeps_the_earlier_target: run with --privileged\n" ++
        "SKIP a_read_only_filesystem_keeps_the_earlier_target: run with --privileged\n" ++
        "SKIP a_failing_device_keeps_the_earlier_target: run with --privileged\n" ++
        "SKIP a_byte_copy_shares_its_input_blocks_on_a_cow_filesystem: needs ZPQ_TEST_COW_DIR\n" ++
        "contracts: 14 passed, 4 skipped by named need, 0 failed\n";
    rec.counts = try parseCounts(a, .contracts, log_four, 0);
    try testing.expectEqual(@as(u64, 14), rec.counts.total);
    try testing.expectEqual(@as(u64, 14), rec.counts.passed);
    try testing.expectEqual(@as(?u64, 4), rec.counts.not_run_count);
    try testing.expectEqual(@as(usize, 4), rec.counts.not_run.len);
    try writeReceipt(io, a, dir, rec, log_four);
    const a4 = try assess(a, io, dir, "contracts", sha);
    try testing.expect(a4.why == null);
    try testing.expectEqual(@as(?u64, 4), a4.not_run_count);
    try testing.expect(std.mem.startsWith(u8, a4.not_run.?, "4 not run: "));
    try testing.expect(std.mem.indexOf(u8, a4.not_run.?, "a_full_filesystem_keeps_the_earlier_target (run with --privileged)") != null);
    try testing.expect(std.mem.indexOf(u8, a4.not_run.?, "a_byte_copy_shares_its_input_blocks_on_a_cow_filesystem (needs ZPQ_TEST_COW_DIR)") != null);
    const v4 = try formatVerdict(a, io, dir, "contracts", sha);
    try testing.expectEqual(@as(u8, 0), v4.rc);
    try testing.expect(std.mem.indexOf(u8, v4.text, "PASS contracts (4 not run: ") != null);
    try testing.expect(std.mem.indexOf(u8, v4.text, "verdict: pass (1 stages, 0 failed, 4 not run)") != null);

    // Case 2: none not run (--privileged + COW ran all 18) -> passes and prints "0 not run".
    const log_zero = "PASS all_18\ncontracts: 18 passed, 0 skipped by named need, 0 failed\n";
    rec.counts = try parseCounts(a, .contracts, log_zero, 0);
    try testing.expectEqual(@as(?u64, 0), rec.counts.not_run_count);
    try testing.expectEqual(@as(usize, 0), rec.counts.not_run.len);
    try writeReceipt(io, a, dir, rec, log_zero);
    const a0 = try assess(a, io, dir, "contracts", sha);
    try testing.expect(a0.why == null);
    try testing.expectEqualStrings("0 not run", a0.not_run.?);
    const v0 = try formatVerdict(a, io, dir, "contracts", sha);
    try testing.expectEqual(@as(u8, 0), v0.rc);
    try testing.expect(std.mem.indexOf(u8, v0.text, "PASS contracts (0 not run)\n") != null);
    try testing.expect(std.mem.indexOf(u8, v0.text, "verdict: pass (1 stages, 0 failed, 0 not run)") != null);

    // Case 3: old receipt JSON missing not_run_count -> rejected as stale/unknown, never read as "0 not run".
    const log_old = "contracts: 14 passed, 4 skipped by named need, 0 failed\n";
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(log_old, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = try std.fmt.allocPrint(a, "{s}/contracts.log", .{dir}),
        .data = log_old,
    });
    const old_json = try std.fmt.allocPrint(
        a,
        "{{\"version\":1,\"header\":{{\"sha\":\"{s}\",\"tree_clean\":true,\"host\":\"h\",\"kernel\":\"k\",\"os\":\"Linux\",\"zig\":\"0.17.1\",\"duckdb_sha256\":\"d\",\"artifacts\":[],\"cases_sha256\":\"c\",\"fixtures\":\"f\"}},\"stage\":\"contracts\",\"tier\":\"full\",\"kind\":\"contracts\",\"argv\":[\"contracts.py\"],\"rc\":0,\"timed_out\":false,\"seconds\":1.0,\"log_sha256\":\"{s}\",\"counts\":{{\"total\":14,\"passed\":14,\"failed\":0,\"skipped\":0,\"skips\":[],\"pinned\":[]}}}}",
        .{ sha, hex },
    );
    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = try std.fmt.allocPrint(a, "{s}/contracts.json", .{dir}),
        .data = old_json,
    });
    const a_old = try assess(a, io, dir, "contracts", sha);
    try testing.expect(a_old.why != null);
    try testing.expect(std.mem.indexOf(u8, a_old.why.?, "stale receipt") != null);
    try testing.expect(a_old.not_run == null);
    const v_old = try formatVerdict(a, io, dir, "contracts", sha);
    try testing.expectEqual(@as(u8, 1), v_old.rc);
    try testing.expect(std.mem.indexOf(u8, v_old.text, "FAIL contracts: stale receipt") != null);

    // Case 4: inconsistent not_run_count vs named entries -> rejected.
    rec.counts = .{ .total = 14, .passed = 14, .not_run_count = 4, .not_run = &.{.{ .name = "only_one", .need = "privileged" }} };
    try writeReceipt(io, a, dir, rec, log_four);
    const a_bad = try assess(a, io, dir, "contracts", sha);
    try testing.expect(a_bad.why != null);
    try testing.expect(std.mem.indexOf(u8, a_bad.why.?, "4 not run, 1 named") != null);
}
