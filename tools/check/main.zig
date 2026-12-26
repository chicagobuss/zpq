//! zpq-check: the correctness runner. Every case runs the program `zpq`, as its users do; DuckDB 2.0 is the oracle
//! (tools/check/oracle.zig); PyArrow is the strict reader of files zpq writes (tools/check/readback.py).
//!
//!   zpq-check --cases tools/check/cases/agg.json [--cases ...] [--duckdb PATH] [--python PATH] [--work DIR]
//!             [--cache DIR | --no-cache] [--only ID] [--limit N]
//!
//! A case runs at each of its axis points, which must give byte-identical output (or the same refusal); its
//! expectation is then checked once, at the first point. Case files are documented in tools/check/README.md.

const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("zpq");
const engine = zpq.engine;
const forcing = @import("forcing.zig");
const compare = @import("compare.zig");
const parity = @import("parity.zig");
const oracle_mod = @import("oracle.zig");
const verdict = @import("verdict.zig");
const verdicts = @import("verdicts.zig");
const receipt = @import("receipt.zig");
const case_workers = @import("case_workers.zig");

const usage =
    \\zpq-check --cases FILE [--cases FILE ...] [--duckdb PATH] [--python PATH] [--zpq PATH] [--data DIR] [--work DIR]
    \\          [--cache DIR | --no-cache] [--only ID] [--limit N] [--parity-case ID --force K=V ...]
    \\          [--case-jobs N]  run the complete set of files across N processes (default 1)
    \\          [--bless]     rewrite goldens from this run's output (never exits 0)
    \\zpq-check --self-test      the runner fails on the answers and refusals it must reject
    \\zpq-check stage --name N --dir D --kind units|cases|contracts|plain
    \\          [--timeout S] [--artifact NAME=PATH]... -- ARGV...
    \\                           run one tier stage; leave its log and receipt in D
    \\zpq-check --cases ... --contracts-only   check every case's asserted verdicts against the type contracts, run nothing
    \\zpq-check --cases ... --manifest PATH [--answers-only --reuse-fixtures]
    \\          [--max-expression-depth N --leave-out-depth-limited]
    \\                           hash each case's answer; manifest-diff compares hosts, or a limit raised to N
    \\zpq-check manifest-diff REF OTHER
    \\zpq-check verdict --dir D --expect STAGE,... [--sha SHA]
    \\                           pass only on a receipt per stage for SHA (HEAD)
    \\zpq-check compare [--duckdb PATH] [--python PATH] [--cache DIR | --no-cache] [--threads N]
    \\                           judge other engines' answers (bench/): one JSON request per
    \\                           stdin line, one {"ok", "reason"} line back
    \\
;

const Query = struct {
    aggregate: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    columns: ?[]const []const u8 = null,
    select: ?[]const u8 = null,
    codec: ?[]const u8 = null,
};

const Emit = enum { answer, answer_parquet, rows, rows_parquet, copy };

const Point = struct {
    jobs: ?usize = null,
    /// "" clears the case's budget at this point.
    max_memory: ?[]const u8 = null,
    force: ?std.json.ArrayHashMap([]const u8) = null,
    scan_all: ?bool = null,
    /// The case's input out of the page cache (synced, `POSIX_FADV_DONTNEED`, `mincore`-verified) or wholly in it
    /// (read through, verified) before this point runs: a query must answer or refuse alike either way. Linux only;
    /// elsewhere the point runs as it finds the file.
    page_cache: ?PageCache = null,
    /// A row route is checked at this point, independently of byte/error parity with the other points.
    row_route: ?enum { old, gather } = null,
    took: ?[]const []const u8 = null,
};

const PageCache = enum { evicted, resident };

/// Put `path` out of the page cache or wholly in it (`Point.page_cache`), and verify it. Eviction is retried a few
/// times: pages another process holds mapped stay until it lets go.
fn placeInPageCache(path: []const u8, want: PageCache) !void {
    if (@import("builtin").os.tag != .linux) return;
    const linux = std.os.linux;
    const fd = try std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
    defer _ = linux.close(fd);
    var st: linux.Statx = undefined;
    if (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .SIZE = true }, &st)) != .SUCCESS) return error.PageCacheStat;
    const size: usize = @intCast(st.size);
    if (size == 0) return;
    const page = std.heap.pageSize();
    const pages = (size + page - 1) / page;
    var attempt: usize = 0;
    while (attempt < 5) : (attempt += 1) {
        switch (want) {
            .evicted => {
                _ = linux.fdatasync(fd);
                _ = linux.fadvise(fd, 0, 0, linux.POSIX_FADV.DONTNEED);
            },
            .resident => {
                var buf: [1 << 16]u8 = undefined;
                var off: usize = 0;
                while (off < size) {
                    const n = linux.pread(fd, &buf, buf.len, @intCast(off));
                    if (linux.errno(n) != .SUCCESS or n == 0) return error.PageCacheRead;
                    off += n;
                }
            },
        }
        if (try residentPages(fd, size, pages) == if (want == .evicted) 0 else pages) return;
    }
    return error.PageCacheNotPlaced;
}

fn residentPages(fd: i32, size: usize, pages: usize) !usize {
    const linux = std.os.linux;
    const addr = linux.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, fd, 0);
    if (linux.errno(addr) != .SUCCESS) return error.PageCacheMap;
    defer _ = linux.munmap(@ptrFromInt(addr), size);
    var vec: [4096]u8 = undefined;
    var count: usize = 0;
    var at: usize = 0;
    while (at < pages) {
        const n = @min(vec.len, pages - at);
        const page = std.heap.pageSize();
        if (linux.errno(linux.mincore(@ptrFromInt(addr + at * page), @min(n * page, size - at * page), &vec)) != .SUCCESS)
            return error.PageCacheMincore;
        for (vec[0..n]) |v| count += v & 1;
        at += n;
    }
    return count;
}

const Refuse = struct {
    @"error": []const u8,
    diag: ?[]const u8 = null,
    /// A second substring the diagnostic must hold.
    also: ?[]const u8 = null,
    /// The refusal printed nothing to stdout first and left no `{out}` file (CLI cases).
    no_output: bool = false,
    /// What the refusal prints to stdout must hold this (`zpq inspect` reports its errors there).
    stdout_has: ?[]const u8 = null,
    /// The whole diagnostic, pinned in tools/check/goldens (`--bless` writes it).
    golden: ?[]const u8 = null,
    /// The CLI's exit status (a named refusal's kind does not carry it).
    exit: ?u8 = null,
    /// DuckDB must refuse too, with a Binder Error, when asked this SQL (`{path}` and `{fixture:NAME}` apply).
    binder_sql: ?[]const u8 = null,
    /// With `binder_sql`, the start of DuckDB's refusal in place of "Binder Error:" (an overflow is an "Out of Range
    /// Error:", a failed conversion a "Conversion Error:").
    duck_error: ?[]const u8 = null,
};

const Case = struct {
    id: []const u8,
    fixture: []const u8 = "main",
    /// A file path used instead of a named fixture.
    input: ?[]const u8 = null,
    /// The arguments of `zpq` (`{path}` is the input). A case without them says its SQL or its flags, and what of the
    /// answer is judged (`emit`); `commandOf` makes the arguments of that. One process per point, bounded by
    /// `timeout_s`, so a crash or hang on hostile input fails this case alone.
    cli: ?[]const []const u8 = null,
    timeout_s: u32 = 60,
    sql: ?[]const u8 = null,
    query: Query = .{},
    emit: Emit = .answer,
    jobs: ?usize = null,
    max_memory: ?[]const u8 = null,
    trust_stats: bool = false,
    scan_all: bool = false,
    force: ?std.json.ArrayHashMap([]const u8) = null,
    /// Explicit points, or the name of a preset in the file's `axes`.
    axes: ?std.json.Value = null,
    oracle: ?verdict.Spec = null,
    refuse: ?Refuse = null,
    /// Byte parity only, with the reason there is no independent oracle.
    same: ?[]const u8 = null,
    /// Why hosts may answer differently, such as answer or refusal at a budget edge that page size and allocator
    /// granularity decide: the case keeps its own checks but stays out of the cross-host answers manifest.
    host_dependent: ?[]const u8 = null,
    /// Why the default expression depth limit decides this case: it is refused as `QueryTooDeep` at the default and
    /// answers (or is refused otherwise) with the limit raised. A run that compares the default with a raised limit
    /// (`--leave-out-depth-limited`) leaves it out of both manifests; every other manifest keeps it.
    depth_limited: ?[]const u8 = null,
    /// Refusals of these kinds are acceptable answers (identical at every point).
    safe: ?[]const []const u8 = null,
    /// Also write the typed answer at the first point (at `jobs` if given, with no point forcing) and check it with
    /// `compare` against the JSON answer: `product` (and DuckDB's read of it) or `parquet` (PyArrow's read).
    typed: ?struct { compare: []const u8, jobs: ?usize = null } = null,
    /// CLI arguments of a second command that must give the same outcome byte for byte at the first point (two
    /// front doors, or a copy path against the path it must equal); it stands beside any expectation.
    same_as: ?[]const []const u8 = null,
    /// Set from the file's `known_red`: who owns the fix for a path this case does not take yet.
    known_red: ?[]const u8 = null,
    /// The type-contract row (`contract:<type>:<name>`) whose verdict this case asserts, where the scan for bare
    /// calls cannot see it (`verdicts.zig`).
    contract: ?[]const u8 = null,
    /// Paths every point takes alike, each at all points or at none, without saying which: a route that must not
    /// depend on `-j` or the host, where same bytes alone would pass two routes whose answers happen to agree.
    took_alike: ?[]const []const u8 = null,
    /// Set at load by `forBothEngines`: the points of a case without what only the earlier engine understands.
    points: ?[]const Point = null,
};

const Fixture = struct {
    name: ?[]const u8 = null,
    copy: ?[]const u8 = null,
    path: ?[]const u8 = null,
    glob: ?[]const u8 = null,
    recipe: ?[]const u8 = null,
    script: ?[]const u8 = null,
    files: ?[]const []const u8 = null,
    /// The extension of a script's files (`csv` for CSV input); Parquet by default.
    ext: []const u8 = "parquet",
    /// A file zpq itself writes: CLI arguments, `{path}` the file and `{fixture:NAME}` an earlier fixture.
    zpq: ?[]const []const u8 = null,
};

const File = struct {
    fixtures: []const Fixture = &.{},
    schema: ?[]const []const u8 = null,
    /// Shared SQL prologues. A case can name one in oracle.setup.
    setups: ?std.json.ArrayHashMap([]const u8) = null,
    /// Default jobs axis for cases that declare none.
    jobs: ?[]const usize = null,
    axes: ?std.json.ArrayHashMap([]const Point) = null,
    /// Parametric cases, expanded into `cases` at load (see `expand`).
    matrices: []const std.json.Value = &.{},
    /// Declared refusals by case id, for cases a matrix generates.
    refuse: ?std.json.ArrayHashMap(Refuse) = null,
    /// Cases whose `took` path is not taken yet, by case id, each with the work item that owns the fix. The answer
    /// must still be right and the path must still be missed: a case that takes its path fails until its entry is
    /// removed, so the list only shrinks.
    known_red: ?std.json.ArrayHashMap([]const u8) = null,
    /// Not the runner's: the bench's bound on these cases (bench/score.py `bounds`), kept beside the cases it bounds.
    bench: ?std.json.Value = null,
    cases: []const Case = &.{},
};

const Run = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    ctx: *engine.Context,
    oracle: *oracle_mod.Oracle,
    python: []const u8,
    work: []const u8,
    zpq: []const u8 = "zig-out/bin/zpq",
    bless: bool = false,
    blessed: usize = 0,
    /// Root of external data (`{data}` in cases): ClickBench and other files too large for the tree.
    data: ?[]const u8 = null,
    only: ?[]const u8 = null,
    limit: ?usize = null,
    /// Lives as long as the run: the answers manifest's lines.
    keep: std.mem.Allocator = undefined,
    /// Per case, the hash of what zpq produced: diffed across hosts (`manifest-diff`), the architecture check.
    manifest: ?*std.ArrayList([]const u8) = null,
    /// Cases the manifest leaves out, and why: a host shapes their output (`hostDependent`), or the default depth limit
    /// decides them and the run compares it with a raised one (`depth_limited`). Printed beside its size, so a run's
    /// coverage is never only a line count.
    left_out_host: usize = 0,
    left_out_depth: usize = 0,
    /// Record outcomes without judging them: a host with no oracle or PyArrow hashes answers for the manifest.
    answers_only: bool = false,
    /// Keep fixtures already in the work directory (shipped from the reference host) instead of making them.
    reuse_fixtures: bool = false,
    /// Every query runs with the expression depth limit raised to this (`zpq query --max-expression-depth`, and the
    /// in-process parse). Raising it changes no answer: its manifest is the default's, but for `depth_limited` cases.
    max_expression_depth: ?u32 = null,
    /// Leave the `depth_limited` cases out of the manifest: both runs of a default-against-raised comparison say so,
    /// and no other manifest (the CPU parity, the cross-host check) does, so an explicit-flag case and a depth refusal
    /// stay in them.
    leave_out_depth_limited: bool = false,
    /// The type contracts' rows, loaded before any case runs (`verdicts.zig`).
    contracts: verdicts.Table = undefined,
    /// Check cases' asserted verdicts against the contracts and run no query.
    contracts_only: bool = false,
    counts: case_workers.Counts = .{},
};

/// What the expression program's parity check did in this run (`parity.zig`), added up from the log every process
/// wrote. The run fails here, whatever its cases reported, when the log is not the one this runner started, a process
/// left its account open or too few of the processes the run started are in it, a program differed from its tree or
/// had other roots than its query, or a plan-time question was answered by the tree with no declared reason.
fn parityGate(arena: std.mem.Allocator, io: std.Io, path: []const u8, spawned: u64) bool {
    // The check reads its switch from the environment through libc, which this OS does not give it: a run that asked
    // for parity there has none, and says so.
    if (comptime @import("builtin").os.tag == .windows) {
        std.debug.print("check: expr program parity FAILED: the check cannot run on this OS: no evidence\n", .{});
        return false;
    }
    const text = std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(512 << 20)) catch {
        std.debug.print("check: expr program parity FAILED: the log {s} cannot be read: no evidence\n", .{path});
        return false;
    };
    const summary = parity.read(text, spawned);
    parity.print(summary);
    if (summary.failure()) |why| {
        std.debug.print("check: expr program parity FAILED: {s}\n", .{why});
        return false;
    }
    return true;
}

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    if (comptime @import("builtin").os.tag != .windows and std.posix.mode_t != u0) {
        // Normalize umask to standard user 022 so restrictive host umasks (e.g. 077)
        // cannot mask scratch-directory permission bugs in direct `zig build check` or CI runs.
        _ = std.c.umask(0o022);
    }

    var case_files: std.ArrayList([]const u8) = .empty;
    var duckdb: []const u8 = "";
    var python: []const u8 = ".venv/bin/python";
    var work: []const u8 = ""; // resolved after the arguments: the default needs HOME, and subcommands do not
    var zpq_bin: []const u8 = "zig-out/bin/zpq";
    var data_root: ?[]const u8 = null;
    var bless = false;
    var cache: ?[]const u8 = null;
    var no_cache = false;
    var only: ?[]const u8 = null;
    var limit: ?usize = null;
    var parity_case: ?[]const u8 = null;
    var forced: std.ArrayList([]const u8) = .empty;
    var self_test = false;
    var manifest_path: ?[]const u8 = null;
    var answers_only = false;
    var reuse_fixtures = false;
    var max_expression_depth: ?u32 = null;
    var leave_out_depth_limited = false;
    var contracts_only = false;
    var jobs: u8 = 1;
    var worker_result: ?[]const u8 = null;
    var worker_lock: ?c_int = null;
    var worker_indices: std.ArrayList(usize) = .empty;

    var iter = std.process.Args.Iterator.init(init.minimal.args);
    const exe = iter.next() orelse return error.BadArgs;
    {
        var rest: std.ArrayList([]const u8) = .empty;
        var peek = std.process.Args.Iterator.init(init.minimal.args);
        _ = peek.next();
        const sub = peek.next() orelse "";
        while (peek.next()) |a| try rest.append(arena, a);
        if (std.mem.eql(u8, sub, "stage")) std.process.exit(try receipt.stageMain(arena, io, gpa, rest.items));
        if (std.mem.eql(u8, sub, "verdict")) std.process.exit(try receipt.verdictMain(arena, io, rest.items));
        if (std.mem.eql(u8, sub, "manifest-diff")) std.process.exit(try receipt.manifestDiffMain(arena, io, rest.items));
        if (std.mem.eql(u8, sub, "compare")) return compareMain(gpa, io, rest.items);
    }
    while (iter.next()) |arg| {
        const eq = std.mem.eql;
        if (eq(u8, arg, "--help") or eq(u8, arg, "-h")) {
            std.debug.print("{s}", .{usage});
            return;
        } else if (eq(u8, arg, "--cases")) {
            try case_files.append(arena, iter.next() orelse return error.BadArgs);
        } else if (eq(u8, arg, "--duckdb")) {
            duckdb = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--python") or eq(u8, arg, "--pyarrow")) {
            python = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--bless")) {
            bless = true;
        } else if (eq(u8, arg, "--data")) {
            data_root = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--zpq")) {
            zpq_bin = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--work")) {
            work = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--cache")) {
            cache = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--self-test")) {
            self_test = true;
        } else if (eq(u8, arg, "--case-jobs")) {
            jobs = try std.fmt.parseInt(u8, iter.next() orelse return error.BadArgs, 10);
            if (jobs == 0) return error.BadArgs;
        } else if (eq(u8, arg, "--case-worker")) {
            worker_result = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--case-lock")) {
            worker_lock = try std.fmt.parseInt(c_int, iter.next() orelse return error.BadArgs, 10);
        } else if (eq(u8, arg, "--case-index")) {
            try worker_indices.append(arena, try std.fmt.parseInt(usize, iter.next() orelse return error.BadArgs, 10));
        } else if (eq(u8, arg, "--no-cache")) {
            no_cache = true;
        } else if (eq(u8, arg, "--only")) {
            only = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--parity-case")) {
            parity_case = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--force")) {
            try forced.append(arena, iter.next() orelse return error.BadArgs);
        } else if (eq(u8, arg, "--manifest")) {
            manifest_path = iter.next() orelse return error.BadArgs;
        } else if (eq(u8, arg, "--answers-only")) {
            answers_only = true;
        } else if (eq(u8, arg, "--contracts-only")) {
            contracts_only = true;
        } else if (eq(u8, arg, "--reuse-fixtures")) {
            reuse_fixtures = true;
        } else if (eq(u8, arg, "--leave-out-depth-limited")) {
            leave_out_depth_limited = true;
        } else if (eq(u8, arg, "--max-expression-depth")) {
            const text = iter.next() orelse return error.BadArgs;
            max_expression_depth = zpq.core.limits.parseDepth(text) orelse return error.BadArgs;
        } else if (eq(u8, arg, "--limit")) {
            limit = try std.fmt.parseInt(usize, iter.next() orelse return error.BadArgs, 10);
        } else return error.BadArgs;
    }
    if (case_files.items.len == 0 and !self_test) return error.BadArgs;
    // Anchor the binary to the invocation cwd without changing how symlinks and `..` resolve.
    if (!std.fs.path.isAbsolute(zpq_bin)) {
        zpq_bin = try std.fs.path.join(arena, &.{ try std.process.currentPathAlloc(io, arena), zpq_bin });
    }
    const home = std.mem.span(std.c.getenv("HOME") orelse return error.BadArgs);
    if (work.len == 0) work = try defaultWork(
        arena,
        init.minimal.environ.getAlloc(arena, "ZPQ_CHECK_WORK") catch null,
        init.minimal.environ.getAlloc(arena, "XDG_CACHE_HOME") catch null,
        home,
    );
    if (duckdb.len == 0) duckdb = try std.fmt.allocPrint(arena, "{s}/.cache/zpq-duckdb2/bin-2.0.1/duckdb", .{home});
    if (no_cache) cache = null else if (cache == null) cache =
        try std.fmt.allocPrint(arena, "{s}/.cache/zpq-check/oracle", .{home});
    const tz = if (std.c.getenv("TZ")) |t| std.mem.span(t) else "";

    if (jobs > 1 or worker_result != null) {
        if (!case_workers.supported or self_test or bless or only != null or limit != null or parity_case != null or
            forced.items.len != 0 or manifest_path != null or answers_only or reuse_fixtures or contracts_only or
            max_expression_depth != null or leave_out_depth_limited)
            return error.BadArgs;
    }
    if (worker_result != null) {
        if (jobs != 1 or worker_lock == null or worker_indices.items.len == 0) return error.BadArgs;
        for (worker_indices.items, 0..) |index, i| {
            if (index >= case_files.items.len or (i != 0 and worker_indices.items[i - 1] >= index))
                return error.BadArgs;
        }
    } else if (worker_lock != null or worker_indices.items.len != 0) return error.BadArgs;

    try std.Io.Dir.cwd().createDirPath(io, work);
    // In a sharded run the coordinator takes the ordinary exclusive lock. Workers inherit the same descriptor.
    const lock = if (comptime case_workers.supported) blk: {
        if (worker_lock) |fd| {
            try case_workers.checkLock(arena, io, work, fd);
            break :blk null;
        }
        break :blk try holdWorkDir(arena, io, work);
    } else try holdWorkDir(arena, io, work);
    const inputs: Inputs = if (self_test)
        .{ .files = &.{}, .contracts = verdicts.Table.init(arena) }
    else
        try loadInputs(arena, io, case_files.items, parity_case == null);
    if (worker_lock == null and !self_test and (forced.items.len > 0 or namesEngine(inputs.files)))
        try proveEngines(gpa, arena, io, init.minimal.environ, zpq_bin);
    // The expression program's parity check logs from the runner and every CLI it starts.
    const parity_log: ?[]const u8 = if (std.c.getenv("ZPQ_EXPR_PARITY_LOG")) |p| std.mem.span(p) else null;
    if (comptime case_workers.supported) {
        const shard_count = @min(jobs, case_files.items.len);
        if (shard_count > 1) {
            if (parity_log) |path| try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = "" });
            var env = try init.minimal.environ.createMap(arena);
            var args: std.ArrayList([]const u8) = .empty;
            try args.appendSlice(arena, &.{
                exe,           "--duckdb",                                             duckdb, "--python", python, "--work", work, "--zpq", zpq_bin,
                "--case-lock", try std.fmt.allocPrint(arena, "{d}", .{lock.?.handle}),
            });
            if (cache) |path| {
                try args.appendSlice(arena, &.{ "--cache", path });
            } else try args.append(arena, "--no-cache");
            if (data_root) |path| try args.appendSlice(arena, &.{ "--data", path });
            for (case_files.items) |path| try args.appendSlice(arena, &.{ "--cases", path });
            const summary = try case_workers.run(arena, io, &env, args.items, work, case_files.items, shard_count, parity_log);
            const parity_ok = if (parity_log) |path| parityGate(arena, io, path, summary.counts.spawned) else true;
            summary.counts.print(cache != null);
            if (summary.counts.failed != 0 or !summary.parity_ok or !parity_ok) std.process.exit(1);
            if (summary.counts.total == 0) return error.NoChecks;
            return;
        }
    }
    if (parity_log) |path| {
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = parity.marker ++ "\n" });
        zpq.core.expr.program_check.begin();
    }
    var ctx: engine.Context = .{ .gpa = gpa, .env = init.minimal.environ, .io = io };
    forcing.cli_overrides = forced.items;
    forcing.observe = parity_case != null;
    defer forcing.deinit(gpa);
    var bindings: std.ArrayList(forcing.Binding) = .empty;
    defer while (bindings.pop()) |binding| {
        var b = binding;
        b.deinit();
    };
    for (forced.items) |entry| {
        const at = std.mem.indexOfScalar(u8, entry, '=') orelse return error.BadArgs;
        const name = try arena.dupeSentinel(u8, entry[0..at], 0);
        try bindings.append(arena, try forcing.bind(gpa, &ctx, name, entry[at + 1 ..]));
    }
    zpq.core.expr.sql_parser.diagnostic_fn = captureDiag;
    defer zpq.core.expr.sql_parser.diagnostic_fn = null;

    var oracle = try oracle_mod.Oracle.init(gpa, io, duckdb, cache, tz);
    var manifest: std.ArrayList([]const u8) = .empty;
    defer manifest.deinit(gpa);
    var run: Run = .{
        .gpa = gpa,
        .io = io,
        .ctx = &ctx,
        .oracle = &oracle,
        .python = python,
        .work = work,
        .zpq = zpq_bin,
        .data = data_root,
        .bless = bless,
        .only = only,
        .limit = limit,
        .keep = arena,
        .manifest = if (manifest_path != null) &manifest else null,
        .answers_only = answers_only,
        .reuse_fixtures = reuse_fixtures,
        .max_expression_depth = max_expression_depth,
        .leave_out_depth_limited = leave_out_depth_limited,
        .contracts = inputs.contracts,
        .contracts_only = contracts_only,
    };

    if (self_test) return selfTest(&run, arena);

    var sections: std.ArrayList(case_workers.Section) = .empty;
    var worker_next: usize = 0;
    for (case_files.items, inputs.files, 0..) |path, file, index| {
        var start: usize = 0;
        if (comptime case_workers.supported) {
            if (worker_result != null) {
                if (worker_next == worker_indices.items.len or worker_indices.items[worker_next] != index) continue;
                worker_next += 1;
                start = try case_workers.logOffset();
            }
        }
        const key = std.fs.path.stem(path);
        for (file.cases) |c| {
            if (c.refuse != null) run.counts.declared_refusals += 1;
        }
        if (parity_case) |want| {
            for (file.cases) |c| if (std.mem.eql(u8, c.id, want)) {
                const fixtures = try prepareFixtures(&run, arena, file, key);
                try runParity(&run, arena, fixtures, fixtures.get(c.fixture) orelse return error.MissingFixture, file, c);
                std.debug.print("check: path-parity case {s}\n", .{c.id});
                return;
            };
            continue;
        }
        if (only) |want| {
            var any = false;
            for (file.cases) |c| any = any or std.mem.eql(u8, c.id, want);
            if (!any) continue;
        }
        const fixtures = try prepareFixtures(&run, arena, file, key);
        for (file.cases) |c| {
            if (only) |want| if (!std.mem.eql(u8, c.id, want)) continue;
            if (run.limit) |n| if (run.counts.total >= n) break;
            var case_arena = std.heap.ArenaAllocator.init(gpa);
            defer case_arena.deinit();
            try runCase(&run, case_arena.allocator(), file, key, fixtures, c);
        }
        if (comptime case_workers.supported) {
            if (worker_result != null)
                try sections.append(arena, .{ .index = index, .start = start, .end = try case_workers.logOffset() });
        }
    }
    if (parity_case) |want| {
        std.debug.print("check: no case {s}\n", .{want});
        return error.MissingCase;
    }

    if (manifest_path) |path| {
        std.mem.sort([]const u8, manifest.items, {}, compare.lessText);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = try std.mem.join(arena, "", manifest.items) });
        std.debug.print("check: answers manifest {s} ({d} cases; left out: {d} host-dependent, {d} depth-limited)\n", .{
            path, manifest.items.len, run.left_out_host, run.left_out_depth,
        });
    }
    run.counts.hits = oracle.hits;
    run.counts.misses = oracle.misses;
    if (parity_log != null) zpq.core.expr.program_check.flush();
    if (worker_result) |path| {
        const result: case_workers.Result = .{ .counts = run.counts, .sections = sections.items };
        const text = try std.json.Stringify.valueAlloc(arena, result, .{});
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = text });
        return;
    }
    const parity_ok = if (parity_log) |path| parityGate(arena, io, path, run.counts.spawned) else true;
    run.counts.print(cache != null);
    if (run.counts.failed != 0 or !parity_ok) std.process.exit(1);
    if (bless) {
        // A bless run is never a verification, even when nothing else failed.
        std.debug.print("check: blessed {d} goldens; review the diff, then run without --bless\n", .{run.blessed});
        std.process.exit(2);
    }
    if (run.counts.total == 0) return error.NoChecks;
    if (limit != null or only != null) {
        std.debug.print("check: limited run; full coverage not established\n", .{});
        std.process.exit(2);
    }
}

const Inputs = struct { files: []const File, contracts: verdicts.Table };

/// `both`: also run on the earlier engine what only that one understands (`forBothEngines`).
fn loadInputs(arena: std.mem.Allocator, io: std.Io, files: []const []const u8, both: bool) !Inputs {
    var contracts = verdicts.Table.init(arena);
    try checkStems(arena, files);
    var ids = std.StringHashMap(void).init(arena);
    const loaded = try arena.alloc(File, files.len);
    // Every worker checks the complete input set before writing fixtures, then runs only its assigned stems.
    for (files, loaded) |path, *loaded_file| {
        const text = try std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(32 << 20));
        loaded_file.* = loadFile(arena, text) catch |err| {
            std.debug.print("{s}: {s}\n", .{ path, @errorName(err) });
            return err;
        };
        // Every file sees the complete type contract table, regardless of which worker runs the contract cases.
        if (std.mem.indexOf(u8, path, "contracts/") != null) {
            for (loaded_file.cases) |c| {
                try contracts.add(c.id, if (c.refuse) |r| .{ .refuses = r.@"error" } else .answers);
            }
        }
        if (both) loaded_file.cases = try forBothEngines(arena, loaded_file.*);
        for (loaded_file.cases) |c| {
            if ((try ids.getOrPut(c.id)).found_existing) {
                std.debug.print("duplicate case id {s}\n", .{c.id});
                return error.DuplicateCase;
            }
        }
    }
    return .{ .files = loaded, .contracts = contracts };
}

// ---- loading: matrices expand into ordinary cases

fn loadFile(arena: std.mem.Allocator, text: []const u8) !File {
    var file = try std.json.parseFromSliceLeaky(File, arena, text, .{ .parse_numbers = false });
    var cases: std.ArrayList(Case) = .empty;
    for (file.matrices) |m| try expand(arena, m, &cases);
    try cases.appendSlice(arena, file.cases);
    if (file.refuse) |declared| {
        var it = declared.map.iterator();
        while (it.next()) |e| {
            const c = for (cases.items) |*c| {
                if (std.mem.eql(u8, c.id, e.key_ptr.*)) break c;
            } else return error.RefusalForNoCase;
            // The declared refusal is this cell's expectation; the matrix's oracle no longer applies to it.
            c.refuse = e.value_ptr.*;
            c.oracle = null;
        }
    }
    if (file.known_red) |red| {
        var it = red.map.iterator();
        while (it.next()) |e| {
            const c = for (cases.items) |*c| {
                if (std.mem.eql(u8, c.id, e.key_ptr.*)) break c;
            } else return error.KnownRedForNoCase;
            if (c.oracle == null or c.oracle.?.took == null) return error.KnownRedWithoutTook;
            if (std.mem.trim(u8, e.value_ptr.*, " ").len == 0) return error.EmptyExpectation;
            c.known_red = e.value_ptr.*;
        }
    }
    if (cases.items.len == 0) return error.EmptyCaseFile;
    for (cases.items) |*c| {
        try checkExpectation(c.*);
        if (file.setups) |setups| if (c.oracle) |*spec| {
            if (spec.setup) |key| if (setups.map.get(key)) |sql| {
                spec.setup = sql;
            };
        };
    }
    file.cases = cases.items;
    return file;
}

// ---- two engines, until the earlier one is deleted: this part goes with it

const engine_switch = "ZPQ_ENGINE";

/// The switches that need not mean the earlier engine. Both read the sizes of the processor's caches, and whether a
/// copied file may share blocks. Only the new one reads after how many rows a tile ends.
fn readByNew(name: []const u8) bool {
    return std.mem.startsWith(u8, name, "ZPQ_HW_") or std.mem.eql(u8, name, "ZPQ_SHARE_BLOCKS") or std.mem.eql(u8, name, "ZPQ_TILE_ROWS");
}

fn namesEngine(files: []const File) bool {
    for (files) |file| for (file.cases) |c| if (c.force) |f| if (f.map.contains(engine_switch)) return true;
    return false;
}

/// Asks the program for each engine once, before the first case. Only a program built with `-Dengine-switch` listens to
/// `ZPQ_ENGINE`. Any other runs the same engine either way, and its answers look right.
fn proveEngines(gpa: std.mem.Allocator, arena: std.mem.Allocator, io: std.Io, environ: std.process.Environ, zpq_bin: []const u8) !void {
    const start = "\"engine\":\"";
    for ([_]?[]const u8{ null, "today", "spine" }) |asked| {
        var env = try environ.createMap(arena);
        if (asked) |name| try env.put(engine_switch, name) else _ = env.swapRemove(engine_switch);
        const out = try oracle_mod.captureTimed(gpa, io, &.{
            zpq_bin,                                                       "query",
            "--summary=json",                                              "--query",
            "SELECT count(*) AS n FROM 'packaging/fixtures/tiny.parquet'",
        }, &env, null);
        defer gpa.free(out.stdout);
        defer gpa.free(out.stderr);
        const ran = if (std.mem.indexOf(u8, out.stderr, start)) |at| std.mem.sliceTo(out.stderr[at + start.len ..], '"') else "without a name";
        if (asked == null) {
            std.debug.print("check: engine {s}, unless a case asks for one\n", .{ran});
        } else if (!std.mem.eql(u8, asked.?, ran)) {
            std.debug.print("check: ZPQ_ENGINE={s} runs the engine {s}; the cases need a zpq built with -Dengine-switch\n", .{ asked.?, ran });
            return error.EngineNotChosen;
        }
    }
}

/// Some cases were written for the earlier engine: they set switches (`force`), name its fast paths or read its traces.
/// Such a case becomes two. `ID` runs as a user runs it: without all that, except for the switches both engines read,
/// and without the points that then repeat another. `ID:today` runs as written, on the earlier engine. A case whose
/// `force` names an engine stays one.
fn forBothEngines(arena: std.mem.Allocator, file: File) ![]const Case {
    var out: std.ArrayList(Case) = .empty;
    for (file.cases) |c| {
        const points = try pointsOf(arena, file, c);
        const names_engine = if (c.force) |f| f.map.contains(engine_switch) else false;
        if (names_engine or !writtenForEarlier(c, points)) {
            try out.append(arena, c);
            continue;
        }
        try out.append(arena, try asShipped(arena, c, points));
        var earlier = c;
        earlier.id = try std.fmt.allocPrint(arena, "{s}:today", .{c.id});
        earlier.force = .{ .map = if (c.force) |f| try f.map.clone(arena) else .empty };
        try earlier.force.?.map.put(arena, engine_switch, "today");
        try out.append(arena, earlier);
    }
    return out.items;
}

fn writtenForEarlier(c: Case, points: []const Point) bool {
    for (points) |p| if (p.force != null or p.took != null or p.row_route != null) return true;
    if (c.force != null or c.took_alike != null or c.known_red != null) return true;
    const o = c.oracle orelse return false;
    if (o.took != null or o.avoided != null or o.max_scans != null) return true;
    for (o.stderr_has orelse &.{}) |text| if (!ofSummary(text)) return true;
    return false;
}

/// Whether a text looked for on stderr is a field of the `--summary=json` line, which every engine prints.
fn ofSummary(text: []const u8) bool {
    for ([_][]const u8{ "\"row_groups_pruned\":", "\"row_groups_in\":", "\"bytes_in\":" }) |field| {
        if (std.mem.startsWith(u8, text, field)) return true;
    }
    return false;
}

fn asShipped(arena: std.mem.Allocator, c: Case, points: []const Point) !Case {
    var plain = c;
    plain.force = try forBoth(arena, c.force);
    plain.took_alike = null;
    plain.known_red = null;
    if (plain.oracle) |*o| {
        o.took = null;
        o.avoided = null;
        o.max_scans = null;
        var texts: std.ArrayList([]const u8) = .empty;
        for (o.stderr_has orelse &.{}) |text| if (ofSummary(text)) try texts.append(arena, text);
        o.stderr_has = if (texts.items.len == 0) null else texts.items;
    }
    var kept: std.ArrayList(Point) = .empty;
    next: for (points) |p| {
        const point: Point = .{
            .jobs = p.jobs,
            .max_memory = p.max_memory,
            .scan_all = p.scan_all,
            .page_cache = p.page_cache,
            .force = try forBoth(arena, p.force),
        };
        for (kept.items) |k| if (samePoint(k, point)) continue :next;
        try kept.append(arena, point);
    }
    plain.points = kept.items;
    return plain;
}

fn samePoint(a: Point, b: Point) bool {
    const memory = if (a.max_memory) |x| (if (b.max_memory) |y| std.mem.eql(u8, x, y) else false) else b.max_memory == null;
    return memory and a.jobs == b.jobs and a.scan_all == b.scan_all and a.page_cache == b.page_cache and
        sameForce(a.force, b.force);
}

const Force = std.json.ArrayHashMap([]const u8);

/// What is left of `force` for an engine that reads only the switches of both. Null if nothing is.
fn forBoth(arena: std.mem.Allocator, force: ?Force) !?Force {
    var kept: Force = .{ .map = .empty };
    var it = (force orelse return null).map.iterator();
    while (it.next()) |e| {
        if (readByNew(e.key_ptr.*)) try kept.map.put(arena, e.key_ptr.*, e.value_ptr.*);
    }
    return if (kept.map.count() == 0) null else kept;
}

fn sameForce(a: ?Force, b: ?Force) bool {
    const x = a orelse return b == null;
    const y = b orelse return false;
    if (x.map.count() != y.map.count()) return false;
    var it = x.map.iterator();
    while (it.next()) |e| if (!std.mem.eql(u8, y.map.get(e.key_ptr.*) orelse return false, e.value_ptr.*)) return false;
    return true;
}

test "a case with switches of the earlier engine runs on both, each as it should" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const file = try loadFile(arena,
        \\{"axes": {"two": [{"jobs": 1}, {"jobs": 4, "force": {"ZPQ_DENSE": "0"}}]}, "cases": [
        \\ {"id": "plain", "sql": "SELECT 1", "same": "x", "axes": [{"jobs": 1}, {"jobs": 4}]},
        \\ {"id": "marked", "sql": "SELECT 1", "axes": [{"jobs": 1, "took": ["row_heap"]}, {"jobs": 1, "force": {"ZPQ_ROWS_RUN": "1"}},
        \\   {"jobs": 1, "max_memory": "1MB"}, {"jobs": 4}, {"jobs": 4, "max_memory": "1MB"}],
        \\   "oracle": {"compare": "ordered", "sql": "SELECT 1", "took": ["row_heap"], "stderr_has": ["decision=admit", "\"bytes_in\":0"]}},
        \\ {"id": "preset", "sql": "SELECT 1", "same": "x", "axes": "two"},
        \\ {"id": "sized", "sql": "SELECT 1", "same": "x", "axes": [{"jobs": 1, "force": {"ZPQ_HW_L2_BYTES": "4096", "ZPQ_DENSE": "0"}},
        \\   {"jobs": 1, "force": {"ZPQ_HW_L2_BYTES": "4096"}}, {"jobs": 1, "force": {"ZPQ_HW_L2_BYTES": "8192"}}, {"jobs": 1}]},
        \\ {"id": "own:today", "sql": "SELECT 1", "same": "x", "force": {"ZPQ_ENGINE": "today", "ZPQ_DENSE": "0"}}]}
    );
    const cases = try forBothEngines(arena, file);
    const want = [_][]const u8{ "plain", "marked", "marked:today", "preset", "preset:today", "sized", "sized:today", "own:today" };
    try std.testing.expectEqual(want.len, cases.len);
    for (want, cases) |id, c| try std.testing.expectEqualStrings(id, c.id);

    // As shipped: one worker and four, each without a limit and with it, and nothing of the earlier engine's.
    const shipped = try pointsOf(arena, file, cases[1]);
    try std.testing.expectEqual(4, shipped.len);
    try std.testing.expect(!writtenForEarlier(cases[1], shipped));
    try std.testing.expectEqualStrings("\"bytes_in\":0", cases[1].oracle.?.stderr_has.?[0]);
    try std.testing.expectEqual(1, cases[1].oracle.?.stderr_has.?.len);
    try std.testing.expectEqual(2, (try pointsOf(arena, file, cases[3])).len);

    // The cache sizes stay: two of them, and the point without one.
    const sized = try pointsOf(arena, file, cases[5]);
    try std.testing.expectEqual(3, sized.len);
    try std.testing.expectEqual(1, sized[0].force.?.map.count());
    try std.testing.expectEqualStrings("4096", sized[0].force.?.map.get("ZPQ_HW_L2_BYTES").?);
    try std.testing.expectEqualStrings("8192", sized[1].force.?.map.get("ZPQ_HW_L2_BYTES").?);
    try std.testing.expectEqual(null, sized[2].force);

    // On the earlier engine: as written.
    try std.testing.expectEqualStrings("today", cases[2].force.?.map.get(engine_switch).?);
    try std.testing.expectEqual(5, (try pointsOf(arena, file, cases[2])).len);
    try std.testing.expectEqualStrings("row_heap", cases[2].oracle.?.took.?[0]);
    try std.testing.expectEqual(null, cases[1].force);
}

/// Exactly one expectation, and none that is empty: a second declaration could otherwise waive the first's check.
fn checkExpectation(c: Case) !void {
    const value = c.oracle != null or c.typed != null;
    const n = @as(u8, @intFromBool(value)) + @intFromBool(c.refuse != null) + @intFromBool(c.same != null) +
        @intFromBool(c.safe != null);
    if (n != 1) {
        std.debug.print("case {s}: declare exactly one of oracle/typed, refuse, same or safe ({d} given)\n", .{
            c.id,
            n,
        });
        return if (n == 0) error.NoExpectation else error.ConflictingExpectations;
    }
    if (c.same) |note| if (std.mem.trim(u8, note, " ").len == 0) return error.EmptyExpectation;
    if (c.host_dependent) |why| if (std.mem.trim(u8, why, " ").len == 0) return error.EmptyExpectation;
    if (c.safe) |kinds| if (kinds.len == 0) return error.EmptyExpectation;
}

/// A matrix is {"vars": {DIM: {NAME: {VAR: VALUE}}}, "cells": {NAME: [NAME]}?, "defaults": {VAR: VALUE}?,
/// "case": TEMPLATE}. Every combination
/// of one entry per dimension (or, with `cells`, the listed pairs of the first two) instantiates TEMPLATE: a string
/// that is exactly "${VAR}" becomes VAR's value (null when the entry lacks it), "${DIM}" is the entry's name, and
/// other strings interpolate; a list element that is exactly "${VAR}" splices VAR's list. Values may themselves
/// refer to other variables.
fn expand(arena: std.mem.Allocator, m: std.json.Value, out: *std.ArrayList(Case)) !void {
    const vars = m.object.get("vars").?.object;
    const dims = vars.keys();
    var pick = try arena.alloc(usize, dims.len);
    @memset(pick, 0);
    const cells = m.object.get("cells");
    while (true) {
        var env: std.StringArrayHashMapUnmanaged(std.json.Value) = .empty;
        if (m.object.get("defaults")) |defaults| {
            var it = defaults.object.iterator();
            while (it.next()) |e| try env.put(arena, e.key_ptr.*, e.value_ptr.*);
        }
        var keep = true;
        for (dims, 0..) |dim, d| {
            const entries = vars.get(dim).?.object;
            const name = entries.keys()[pick[d]];
            try env.put(arena, dim, .{ .string = name });
            var it = entries.values()[pick[d]].object.iterator();
            while (it.next()) |e| try env.put(arena, e.key_ptr.*, e.value_ptr.*);
        }
        if (cells) |listed| {
            const first = env.get(dims[0]).?.string;
            const second = env.get(dims[1]).?.string;
            keep = false;
            if (listed.object.get(first)) |names| for (names.array.items) |n| {
                keep = keep or std.mem.eql(u8, n.string, second);
            };
        }
        if (keep) {
            const instance = try instantiate(arena, m.object.get("case").?, &env);
            try out.append(arena, try std.json.parseFromValueLeaky(Case, arena, instance, .{}));
        }
        var d = dims.len;
        while (d > 0) {
            d -= 1;
            pick[d] += 1;
            if (pick[d] < vars.get(dims[d]).?.object.count()) break;
            pick[d] = 0;
        } else return;
    }
}

fn instantiate(
    arena: std.mem.Allocator,
    t: std.json.Value,
    env: *std.StringArrayHashMapUnmanaged(std.json.Value),
) !std.json.Value {
    switch (t) {
        .string => |s| {
            if (std.mem.startsWith(u8, s, "${") and std.mem.endsWith(u8, s, "}") and
                std.mem.indexOfScalarPos(u8, s, 2, '$') == null)
            {
                const v = env.get(s[2 .. s.len - 1]) orelse return .null;
                return instantiate(arena, v, env);
            }
            if (std.mem.indexOf(u8, s, "${") == null) return t;
            var text: []const u8 = s;
            for (0..4) |_| {
                var outbuf: std.ArrayList(u8) = .empty;
                var rest = text;
                while (std.mem.indexOf(u8, rest, "${")) |at| {
                    const end = std.mem.indexOfScalarPos(u8, rest, at, '}') orelse return error.BadTemplate;
                    try outbuf.appendSlice(arena, rest[0..at]);
                    const v = env.get(rest[at + 2 .. end]) orelse std.json.Value.null;
                    switch (v) {
                        .string => |x| try outbuf.appendSlice(arena, x),
                        .null => {},
                        else => return error.BadTemplate,
                    }
                    rest = rest[end + 1 ..];
                }
                try outbuf.appendSlice(arena, rest);
                text = outbuf.items;
                if (std.mem.indexOf(u8, text, "${") == null) break;
            }
            return .{ .string = text };
        },
        .array => |xs| {
            var out = std.array_list.Managed(std.json.Value).init(arena);
            for (xs.items) |x| switch (try instantiate(arena, x, env)) {
                // An element that is exactly "${VAR}" naming a list splices it (flag lists in `cli`).
                .array => |inner| if (x == .string)
                    try out.appendSlice(inner.items)
                else
                    try out.append(.{ .array = inner }),
                else => |v| try out.append(v),
            };
            return .{ .array = out };
        },
        .object => |o| {
            var out: std.json.ObjectMap = .empty;
            var it = o.iterator();
            while (it.next()) |e| {
                // A field whose variable is unset disappears; a literal null stays.
                const v = try instantiate(arena, e.value_ptr.*, env);
                if (v != .null or e.value_ptr.* == .null) try out.put(arena, e.key_ptr.*, v);
            }
            return .{ .object = out };
        },
        else => return t,
    }
}

/// The fixture directory every run on a host shares by default, whatever worktree or scratch directory it runs from:
/// the oracle cache keys a fixture by its absolute path, so byte-identical fixtures hit only when they sit at the same
/// path. `ZPQ_CHECK_WORK` overrides it (tests that want isolation).
fn defaultWork(arena: std.mem.Allocator, override: ?[]const u8, xdg_cache: ?[]const u8, home: []const u8) ![]const u8 {
    if (override) |dir| if (dir.len > 0) return dir;
    if (xdg_cache) |dir| if (dir.len > 0) return std.fs.path.join(arena, &.{ dir, "zpq-check", "work" });
    return std.fs.path.join(arena, &.{ home, ".cache", "zpq-check", "work" });
}

/// Hold an exclusive lock on the work directory until this process and every child it started have exited, so two
/// runs sharing it take turns: fixtures are written in place (DuckDB, zpq and the prepare scripts), and a second run
/// would otherwise read half-written ones. The descriptor is inherited by children (not close-on-exec), so killing
/// only the runner cannot release the lock while a fixture writer it started is still running; the kernel drops it
/// when the last holder exits, however it exits.
fn holdWorkDir(arena: std.mem.Allocator, io: std.Io, work: []const u8) !std.Io.File {
    const path = try std.fs.path.join(arena, &.{ work, ".lock" });
    const file = std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
        error.WouldBlock => blk: {
            std.debug.print("check: work directory {s} is in use by another run; waiting\n", .{work});
            break :blk try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false, .lock = .exclusive });
        },
        else => return err,
    };
    if (builtin.os.tag != .windows) _ = std.c.fcntl(file.handle, std.c.F.SETFD, @as(c_int, 0));
    return file;
}

// ---- fixtures

/// A file's fixtures carry its name, not its position in the list: a position shifts whenever a file is added, and a
/// stale file left at an old position would match a new file's glob. The names share one directory, so they differ, and
/// none holds the '-' that joins a name to its fixture's (foo-bar's files would match foo's `bar-*` glob).
fn checkStems(arena: std.mem.Allocator, paths: []const []const u8) !void {
    var seen = std.StringHashMap(void).init(arena);
    for (paths) |path| {
        const stem = std.fs.path.stem(path);
        if (std.mem.indexOfScalar(u8, stem, '-') != null) {
            std.debug.print("case file {s}: a name with '-' could share files with another's fixtures\n", .{stem});
            return error.CaseFileNameHasDash;
        }
        if ((try seen.getOrPut(stem)).found_existing) {
            std.debug.print("two case files are named {s}; their fixtures would share files\n", .{stem});
            return error.DuplicateCaseFile;
        }
    }
}

fn prepareFixtures(run: *Run, arena: std.mem.Allocator, file: File, key: []const u8) !std.StringHashMap([]const u8) {
    var out = std.StringHashMap([]const u8).init(arena);
    for (file.fixtures) |f| {
        if (f.copy) |sql| {
            const path = try std.fmt.allocPrint(arena, "{s}/{s}-{s}.parquet", .{ run.work, key, f.name.? });
            if (!(run.reuse_fixtures and exists(run, path))) try run.oracle.exec(try replace(arena, sql, "{path}", path));
            try out.put(f.name.?, path);
        } else if (f.path) |path| {
            try out.put(f.name.?, path);
        } else if (f.zpq) |args| {
            const path = try std.fmt.allocPrint(arena, "{s}/{s}-{s}.parquet", .{ run.work, key, f.name.? });
            std.Io.Dir.cwd().deleteFile(run.io, path) catch {};
            var argv: std.ArrayList([]const u8) = .empty;
            try argv.append(arena, run.zpq);
            for (args) |a| try argv.append(arena, try substitute(arena, a, path, out));
            const made = try oracle_mod.capture(run.gpa, run.io, argv.items);
            defer run.gpa.free(made.stdout);
            defer run.gpa.free(made.stderr);
            if (made.code != 0) {
                std.debug.print("fixture {s}: {s}\n", .{ f.name.?, made.stderr });
                return error.Fixture;
            }
            try out.put(f.name.?, path);
        } else if (f.glob) |pattern| {
            try out.put(f.name.?, try std.fmt.allocPrint(arena, "{s}/{s}-{s}", .{ run.work, key, pattern }));
        } else {
            var argv: std.ArrayList([]const u8) = .empty;
            try argv.append(arena, run.python);
            const names = f.files orelse return error.BadFixture;
            if (f.recipe) |recipe| {
                const dir = try std.fmt.allocPrint(arena, "{s}/{s}-recipe", .{ run.work, key });
                try argv.appendSlice(arena, &.{ "tools/zpq-gen", recipe, "--out", dir });
                for (names) |n| try out.put(n, try std.fmt.allocPrint(arena, "{s}/{s}.parquet", .{ dir, n }));
            } else {
                try argv.append(arena, f.script orelse return error.BadFixture);
                for (names) |n| {
                    const path = try std.fmt.allocPrint(arena, "{s}/{s}-{s}.{s}", .{ run.work, key, n, f.ext });
                    try argv.append(arena, path);
                    try out.put(n, path);
                }
            }
            if (run.reuse_fixtures) {
                const all = for (names) |n| {
                    if (!exists(run, out.get(n).?)) break false;
                } else true;
                if (all) continue;
            }
            const made = try oracle_mod.capture(run.gpa, run.io, argv.items);
            defer run.gpa.free(made.stdout);
            defer run.gpa.free(made.stderr);
            if (made.code != 0) {
                std.debug.print("fixture: {s}\n", .{made.stderr});
                return error.Fixture;
            }
        }
    }
    return out;
}

fn exists(run: *Run, path: []const u8) bool {
    return if (std.Io.Dir.cwd().access(run.io, path, .{})) |_| true else |_| false;
}

fn replace(arena: std.mem.Allocator, text: []const u8, key: []const u8, value: []const u8) ![]const u8 {
    return std.mem.replaceOwned(u8, arena, text, key, value);
}

// ---- running a case

threadlocal var diag_buf: [8192]u8 = undefined;
threadlocal var diag_len: usize = 0;

const check_report: zpq.frontend.Report = .{ .write = captureDiag };
fn captureDiag(_: ?*anyopaque, msg: []const u8) void {
    const n = @min(msg.len, diag_buf.len -| diag_len);
    @memcpy(diag_buf[diag_len..][0..n], msg[0..n]);
    diag_len += n;
}

fn diagText() []const u8 {
    return std.mem.trim(u8, diag_buf[0..diag_len], " \t\r\n");
}

const Outcome = union(enum) {
    /// Output bytes (text, or the written file's contents).
    ok: []const u8,
    /// A CLI point's stderr beside its answer: summaries carry timings, so it is not part of the bytes compared.
    ok_cli: struct { bytes: []const u8, stdout: []const u8, stderr: []const u8, path: []const u8 },
    refused: struct { kind: []const u8, line: []const u8, diag: []const u8, stdout: []const u8 = "", wrote: bool =
        false,
    code: u8 = 0 },
};

fn pointsOf(arena: std.mem.Allocator, file: File, c: Case) ![]const Point {
    if (c.points) |set| return set;
    if (c.axes) |axes| switch (axes) {
        .string => |name| return (file.axes orelse return error.UnknownAxes).map.get(name) orelse
            return error.UnknownAxes,
        .array => {
            const parsed = try std.json.parseFromValueLeaky([]const Point, arena, axes, .{});
            if (parsed.len == 0) return error.EmptyAxes;
            return parsed;
        },
        else => return error.BadAxes,
    };
    const jobs = file.jobs orelse return &.{.{}};
    const out = try arena.alloc(Point, jobs.len);
    for (jobs, 0..) |j, i| out[i] = .{ .jobs = j };
    return out;
}

fn runCase(
    run: *Run,
    arena: std.mem.Allocator,
    file: File,
    key: []const u8,
    fixtures: std.StringHashMap([]const u8),
    c: Case,
) !void {
    forcing.refresh(run.ctx);
    const input = if (c.input) |raw| try dataPath(run, arena, raw) else null;
    const fixture = input orelse fixtures.get(c.fixture) orelse {
        std.debug.print("FAIL {s}  no fixture {s}\n", .{ c.id, c.fixture });
        return error.MissingFixture;
    };
    const points = try pointsOf(arena, file, c);
    if (!std.mem.startsWith(u8, c.id, "contract:")) {
        if (try contractClash(run, arena, fixture, c)) |why| {
            run.counts.total += 1;
            run.counts.failed += 1;
            std.debug.print("FAIL {s}  contract: {s}\n", .{ c.id, why });
            return;
        }
        if (run.contracts_only) {
            run.counts.total += 1;
            run.counts.matched += 1;
            return;
        }
    } else if (run.contracts_only) return;
    const checks = points.len + @intFromBool(c.typed != null);
    run.counts.total += checks;
    const why = checkCase(run, arena, file, key, fixtures, fixture, c, points) catch |err|
        try std.fmt.allocPrint(arena, "{s}", .{@errorName(err)});
    if (why) |text| {
        run.counts.failed += checks;
        std.debug.print("FAIL {s}  {s}\n", .{ c.id, text });
        return;
    }
    run.counts.matched += checks;
    if (c.refuse != null) run.counts.expected += checks;
    if (c.same) |note| std.debug.print("BYTE-PARITY {s}: {s}\n", .{ c.id, note });
    if (c.known_red) |owner| {
        run.counts.known_red += 1;
        std.debug.print("KNOWN-RED {s}: path not taken yet, owned by {s}\n", .{ c.id, owner });
    }
    if (c.oracle) |o| if (std.mem.eql(u8, o.compare, "pinned")) std.debug.print("PINNED {s}: {s}\n", .{
        c.id,
        if (o.sql != null and verdict.pinned_by_oracle) "rows, and the oracle" else "rows",
    });
}

/// Null when the verdict `c` asserts agrees with the type contracts (`verdicts.zig`), else why not.
fn contractClash(run: *Run, arena: std.mem.Allocator, fixture: []const u8, c: Case) !?[]const u8 {
    const sql = c.sql orelse if (c.cli) |args| for (args, 0..) |a, i| {
        if (std.mem.eql(u8, a, "--query") and i + 1 < args.len) break args[i + 1];
    } else null else c.query.aggregate;
    // Cached for the run: the case arena dies with the case.
    const types = try verdicts.columnTypes(&run.contracts, run.keep, run.io, fixture);
    const ids = if (sql) |text| try verdicts.calls(arena, text, types) else &.{};
    if (ids.len == 0 and c.contract == null) return null;
    run.counts.contract_asserted += 1;
    const asserted: ?verdicts.Verdict = if (c.refuse) |r| .{ .refuses = r.@"error" } else if (c.safe != null)
        null
    else
        .answers;
    return verdicts.clash(arena, &run.contracts, ids, c.contract, asserted);
}

fn judgeAnswer(
    run: *Run,
    arena: std.mem.Allocator,
    file: File,
    fixture: []const u8,
    c: Case,
    out_path: []const u8,
) !?[]const u8 {
    const spec = c.oracle orelse return null;
    const in: verdict.Inputs = .{
        .arena = arena,
        .io = run.io,
        .gpa = run.gpa,
        .oracle = run.oracle,
        .python = run.python,
        .work = run.work,
        .fixture = fixture,
        .text = "",
        .path = out_path,
        .stderr = "",
        .columns = c.query.columns,
        .select = c.query.select != null,
        .bless = run.bless,
        .blessed = &run.blessed,
    };
    var with_schema = spec;
    if (with_schema.schema == null) with_schema.schema = file.schema;
    if (c.known_red != null) with_schema.took = null;
    return verdict.run(in, with_schema);
}

fn checkCase(
    run: *Run,
    arena: std.mem.Allocator,
    file: File,
    key: []const u8,
    fixtures: std.StringHashMap([]const u8),
    fixture: []const u8,
    raw: Case,
    points: []const Point,
) !?[]const u8 {
    var c = raw;
    if (c.sql) |sql| c.sql = try substitute(arena, sql, fixture, fixtures);
    if (c.cli) |args| {
        const filled = try arena.alloc([]const u8, args.len);
        for (args, 0..) |a, i| filled[i] = try substitute(arena, a, fixture, fixtures);
        c.cli = filled;
    }
    if (c.oracle) |o| {
        if (o.sql) |sql| c.oracle.?.sql = try substitute(arena, sql, fixture, fixtures);
        if (o.whole) |sql| c.oracle.?.whole = try substitute(arena, sql, fixture, fixtures);
        if (o.setup) |sql| c.oracle.?.setup = try substitute(arena, sql, fixture, fixtures);
    }
    if (c.refuse) |r| if (r.binder_sql) |sql| {
        c.refuse.?.binder_sql = try substitute(arena, sql, fixture, fixtures);
    };
    const writes = writesOut(c);
    const extension = if (writes) "parquet" else switch (c.emit) {
        .answer => "json",
        .rows => "jsonl",
        else => "parquet",
    };
    const out_path = try std.fmt.allocPrint(arena, "{s}/{s}-out.{s}", .{ run.work, key, extension });
    // A CLI case can name `{out.SUFFIX}` and the verdict still reads `{out}`. Drop the previous case's file first,
    // so a missing write fails instead of judging that file.
    std.Io.Dir.cwd().deleteFile(run.io, out_path) catch {};
    const answering = if (c.oracle) |o| std.mem.eql(u8, o.compare, "answer") else false;
    var first: ?Outcome = null;
    var alike: u64 = 0;
    for (points, 0..) |point, i| {
        const got = try executeAt(run, arena, fixture, c, point, out_path);
        if (point.took != null or c.took_alike != null) {
            const stderr = if (got == .ok_cli) got.ok_cli.stderr else return try std.fmt.allocPrint(
                arena,
                "point {d}: path assertion requires a successful CLI summary",
                .{i},
            );
            const input: verdict.Inputs = .{ .arena = arena, .io = run.io, .gpa = run.gpa, .oracle = run.oracle, .python = run.python, .work = run.work, .fixture = fixture, .stderr = stderr };
            if (try verdict.missingPath(input, point.took orelse &.{})) |why| return try std.fmt.allocPrint(
                arena,
                "point {d}: {s}",
                .{ i, why },
            );
            var taken: u64 = 0;
            for (c.took_alike orelse &.{}, 0..) |p, bit| {
                if (try verdict.missingPath(input, &.{p}) == null) taken |= @as(u64, 1) << @intCast(bit);
            }
            if (i == 0) alike = taken else if (taken != alike) return try std.fmt.allocPrint(
                arena,
                "point {d} takes the paths {s} unlike point 0 (taken: {b} vs {b})",
                .{ i, try std.mem.join(arena, ",", c.took_alike.?), taken, alike },
            );
        }
        if (answering) switch (got) {
            .refused => {
                if (first) |base| if (base != .refused or !sameOutcome(base, got)) return try std.fmt.allocPrint(
                    arena,
                    "point {d} differs from point 0 ({s})",
                    .{ i, describe(got) },
                );
                if (first == null) first = got;
            },
            .ok, .ok_cli => {
                if (first) |base| if (base == .refused) return try std.fmt.allocPrint(
                    arena,
                    "point {d} differs from point 0 ({s})",
                    .{ i, describe(got) },
                );
                if (try judgeAnswer(run, arena, file, fixture, c, out_path)) |why| return try std.fmt.allocPrint(
                    arena,
                    "point {d}: {s}",
                    .{ i, why },
                );
                if (first == null) first = got;
            },
        } else if (first) |base| {
            if (!sameOutcome(base, got)) return try std.fmt.allocPrint(arena, "point {d} differs from point 0 ({s})", .{
                i,
                describe(got),
            });
        } else first = got;
    }
    const base = first.?;
    if (run.manifest) |m| {
        if (hostDependent(c)) {
            run.left_out_host += 1;
        } else if (run.leave_out_depth_limited and c.depth_limited != null) {
            run.left_out_depth += 1;
        } else {
            try m.append(
                run.gpa,
                try std.fmt.allocPrint(
                    run.keep,
                    "{s}\t{s}\n",
                    .{ c.id, &(try outcomeDigest(arena, run.io, base, fixture, out_path)) },
                ),
            );
        }
    }
    if (run.answers_only) return null;
    if (base == .refused and (std.mem.eql(u8, base.refused.kind, "signal") or
        std.mem.eql(u8, base.refused.kind, "timeout")))
        return try std.fmt.allocPrint(arena, "zpq {s}: {s}", .{ base.refused.kind, base.refused.line });
    if (c.same_as) |args| {
        var other = c;
        const filled = try arena.alloc([]const u8, args.len);
        for (args, 0..) |a, i| filled[i] = try substitute(arena, a, fixture, fixtures);
        other.cli = filled;
        const got = try executeAt(run, arena, fixture, other, points[0], out_path);
        if (!sameOutcome(base, got)) return try std.fmt.allocPrint(arena, "same_as differs ({s})", .{describe(got)});
    }
    if (c.refuse) |r| {
        const refused = switch (base) {
            .refused => |x| x,
            .ok, .ok_cli => return try std.fmt.allocPrint(arena, "zpq answered, expected refusal {s}", .{r.@"error"}),
        };
        if (!std.mem.eql(u8, refused.kind, r.@"error")) return try std.fmt.allocPrint(
            arena,
            "refused {s} (exit {d}), expected {s}",
            .{ refused.kind, refused.code, r.@"error" },
        );
        if (r.exit) |code| if (refused.code != code) return try std.fmt.allocPrint(
            arena,
            "refused with exit {d}, expected {d}",
            .{ refused.code, code },
        );
        if (refused.line.len == 0) return try std.fmt.allocPrint(
            arena,
            "refused without a message ({s})",
            .{refused.kind},
        );
        // The JSON line has quotes and line breaks escaped, so its message is looked at as well.
        const message = jsonField(arena, refused.diag, "message") orelse "";
        for ([_]?[]const u8{ r.diag, r.also }) |maybe| if (maybe) |needle| {
            if (std.mem.indexOf(u8, refused.diag, needle) == null and std.mem.indexOf(u8, message, needle) == null)
                return try std.fmt.allocPrint(arena, "refused ({s}), want {s}", .{ refused.line, needle });
        };
        if (r.no_output and refused.stdout.len != 0)
            return try std.fmt.allocPrint(arena, "refused after printing {d} bytes", .{refused.stdout.len});
        if (r.no_output and refused.wrote) return try arena.dupe(u8, "refused but left an output file");
        if (r.stdout_has) |needle| if (std.mem.indexOf(u8, refused.stdout, needle) == null)
            return try std.fmt.allocPrint(arena, "refusal's stdout lacks {s}", .{needle});
        if (r.golden) |name| {
            const path = try std.fmt.allocPrint(arena, "tools/check/goldens/{s}", .{name});
            const diag = try verdict.unpathed(arena, refused.diag, fixture, out_path);
            if (run.bless) {
                try std.Io.Dir.cwd().createDirPath(run.io, std.fs.path.dirname(path).?);
                try std.Io.Dir.cwd().writeFile(run.io, .{ .sub_path = path, .data = diag });
                run.blessed += 1;
            } else {
                const want = std.Io.Dir.cwd().readFileAlloc(run.io, path, arena, .limited(1 << 20)) catch
                    return try std.fmt.allocPrint(
                        arena,
                        "no golden {s}: review the diagnostic and run --bless",
                        .{path},
                    );
                if (!std.mem.eql(u8, want, diag)) return try std.fmt.allocPrint(
                    arena,
                    "diagnostic differs from {s}",
                    .{path},
                );
            }
        }
        if (r.binder_sql) |sql| {
            const ans = try run.oracle.ask(arena, sql);
            const said = ans.refused orelse return try arena.dupe(u8, "duck answered, zpq refused");
            if (!std.mem.startsWith(u8, said, r.duck_error orelse "Binder Error:")) return try std.fmt.allocPrint(
                arena,
                "duck refused otherwise: {s}",
                .{said},
            );
        }
        run.counts.refusals += points.len;
        std.debug.print("EXPECTED {s} {s} ({d} points)\n", .{ c.id, r.@"error", points.len });
        return null;
    }
    switch (base) {
        .refused => |x| {
            if (c.safe) |kinds| for (kinds) |k| if (std.mem.eql(u8, k, x.kind)) return null;
            return try std.fmt.allocPrint(
                arena,
                "{s}",
                .{if (x.diag.len != 0) x.diag[0..@min(x.diag.len, 180)] else x.kind},
            );
        },
        .ok, .ok_cli => {},
    }
    if (c.same != null or c.safe != null) return null;
    // The typed check reads the same JSON the case's own verdict reads. An answer case has no separate JSON verdict.
    var carry_text: []const u8 = "";
    // Each answer point was judged against the query before the next point overwrote the file.
    if (!answering) {
        const file_out = writes or switch (c.emit) {
            .answer_parquet, .rows_parquet, .copy => true,
            .answer, .rows => false,
        };
        // The first point's output is the one judged; re-run it if a later point overwrote the file.
        if (file_out and points.len > 1) _ = try executeAt(run, arena, fixture, c, points[0], out_path);
        carry_text = switch (base) {
            .ok => |bytes| if (file_out) "" else bytes,
            .ok_cli => |x| x.stdout,
            .refused => unreachable,
        };
        const in: verdict.Inputs = .{
            .arena = arena,
            .io = run.io,
            .gpa = run.gpa,
            .oracle = run.oracle,
            .python = run.python,
            .work = run.work,
            .fixture = fixture,
            .text = carry_text,
            .path = switch (base) {
                .ok_cli => |x| if (writes) x.path else "",
                else => if (file_out) out_path else "",
            },
            .stderr = if (base == .ok_cli) base.ok_cli.stderr else "",
            .columns = c.query.columns,
            .select = c.query.select != null,
            .bless = run.bless,
            .blessed = &run.blessed,
        };
        if (c.oracle) |spec| {
            var with_schema = spec;
            if (with_schema.schema == null) with_schema.schema = file.schema;
            if (c.known_red != null) with_schema.took = null;
            if (try verdict.run(in, with_schema)) |why| return why;
            if (c.known_red) |owner| if (try verdict.missingPath(in, spec.took.?) == null) return try std.fmt.allocPrint(
                arena,
                "known red ({s}) now takes its path: remove it from known_red",
                .{owner},
            );
        }
    }
    if (c.typed) |typed| {
        const path = try std.fmt.allocPrint(arena, "{s}/{s}-typed.parquet", .{ run.work, key });
        var as_parquet = c;
        as_parquet.emit = .answer_parquet;
        as_parquet.force = null;
        const at: Point = .{ .jobs = typed.jobs orelse points[0].jobs, .max_memory = points[0].max_memory };
        switch (try executeAt(run, arena, fixture, as_parquet, at, path)) {
            .refused => |x| return try std.fmt.allocPrint(arena, "typed write refused: {s}", .{x.line}),
            .ok, .ok_cli => {},
        }
        const typed_in: verdict.Inputs = .{
            .arena = arena,
            .io = run.io,
            .gpa = run.gpa,
            .oracle = run.oracle,
            .python = run.python,
            .work = run.work,
            .fixture = fixture,
            .text = carry_text,
            .path = path,
        };
        if (try verdict.run(typed_in, .{ .compare = typed.compare })) |why| return why;
    }
    return null;
}

/// One question per line, `{"fixture", "answer", "parquet", "spec"}`: the answer file (JSON rows, or Parquet when
/// `parquet`) is judged by `spec`, a case's oracle expectation, exactly as a case's output would be.
fn compareMain(gpa: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    var keep_state = std.heap.ArenaAllocator.init(gpa);
    defer keep_state.deinit();
    const keep = keep_state.allocator();
    const home = std.mem.span(std.c.getenv("HOME") orelse return error.BadArgs);
    var duckdb = try std.fmt.allocPrint(keep, "{s}/.cache/zpq-duckdb2/bin-2.0.1/duckdb", .{home});
    var python: []const u8 = ".venv/bin/python";
    var cache: ?[]const u8 = try std.fmt.allocPrint(keep, "{s}/.cache/zpq-check/oracle", .{home});
    var threads: u16 = 1;
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        const value = if (i + 1 < args.len) args[i + 1] else "";
        if (std.mem.eql(u8, a, "--no-cache")) {
            cache = null;
            continue;
        }
        i += 1;
        if (std.mem.eql(u8, a, "--duckdb")) duckdb = try keep.dupe(u8, value) else if (std.mem.eql(u8, a, "--python"))
            python = value
        else if (std.mem.eql(u8, a, "--cache")) cache = value else if (std.mem.eql(u8, a, "--threads"))
            threads = try std.fmt.parseInt(u16, value, 10)
        else
            return error.BadArgs;
    }
    const tz = if (std.c.getenv("TZ")) |t| std.mem.span(t) else "";
    var memo: oracle_mod.Memo = .{ .arena = keep };
    var oracle = try oracle_mod.Oracle.init(gpa, io, duckdb, cache, tz);
    oracle.threads = threads;
    oracle.memo = &memo;
    var in_buf: [1 << 20]u8 = undefined;
    var reader = std.Io.File.stdin().reader(io, &in_buf);
    var out_buf: [4096]u8 = undefined;
    var writer = std.Io.File.stdout().writer(io, &out_buf);
    const Request = struct { fixture: []const u8 = "", answer: []const u8, parquet: bool = false, spec: verdict.Spec };
    while (true) {
        const line = reader.interface.takeDelimiterInclusive('\n') catch |err| switch (err) {
            error.EndOfStream => return,
            else => return err,
        };
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const why: ?[]const u8 = judged: {
            const req = std.json.parseFromSliceLeaky(Request, arena, line, .{ .parse_numbers = false }) catch |err|
                break :judged try std.fmt.allocPrint(arena, "bad request: {t}", .{err});
            const text = if (req.parquet) "" else std.Io.Dir.cwd().readFileAlloc(
                io,
                req.answer,
                arena,
                .limited(1 << 30),
            ) catch |err|
                break :judged try std.fmt.allocPrint(arena, "answer unreadable: {t}", .{err});
            const in: verdict.Inputs = .{
                .arena = arena,
                .io = io,
                .gpa = gpa,
                .oracle = &oracle,
                .python = python,
                .fixture = req.fixture,
                .text = text,
                .path = if (req.parquet) req.answer else "",
            };
            break :judged verdict.run(in, req.spec) catch |err| try std.fmt.allocPrint(arena, "error: {t}", .{err});
        };
        try std.json.Stringify.value(.{ .ok = why == null, .reason = why }, .{}, &writer.interface);
        try writer.interface.writeByte('\n');
        try writer.interface.flush();
    }
}

/// A CLI case that writes `{out}`: its verdict reads that file.
fn writesOut(c: Case) bool {
    const args = c.cli orelse return false;
    // `{out.answer}` and the like are written files too: the verdict reads what they name.
    for (args) |a| if (std.mem.indexOf(u8, a, "{out") != null) return true;
    return false;
}

/// Outputs a host shapes by design, left out of the answers manifest: an explanation sizes the plan from the host's
/// caches and cores, and a profile trace records time.
fn hostDependent(c: Case) bool {
    if (c.host_dependent != null) return true;
    const args = c.cli orelse return false;
    for (args) |arg| if (std.mem.eql(u8, arg, "--explain") or std.mem.eql(u8, arg, "--profile")) return true;
    return false;
}

/// What a host's answer is, for comparing hosts: the bytes, or the refusal's kind, exit and diagnostic, with this
/// run's own paths taken out.
fn outcomeDigest(arena: std.mem.Allocator, io: std.Io, o: Outcome, fixture: []const u8, out_path: []const u8) ![64]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    const bytes = switch (o) {
        .ok => |b| b,
        .ok_cli => |x| try verdict.unpathed(arena, x.bytes, fixture, out_path),
        .refused => "",
    };
    h.update(bytes);
    switch (o) {
        .ok, .ok_cli => {},
        .refused => |x| {
            h.update(try std.fmt.allocPrint(arena, "refused {s} exit {d}\n", .{ x.kind, x.code }));
            h.update(try verdict.unpathed(arena, x.diag, fixture, out_path));
            h.update(x.stdout);
        },
    }
    var digest: [32]u8 = undefined;
    h.final(&digest);
    const hex = std.fmt.bytesToHex(digest, .lower);
    // Preserve the original digest. The fleet retrieves only mismatches
    // from ARM to check the NaN rule against the actual answer bytes.
    if (std.c.getenv("ZPQ_FLEET_EVIDENCE")) |dir| {
        if (std.mem.startsWith(u8, bytes, "PAR1") or std.mem.indexOf(u8, bytes, "nan\"") != null) {
            const path = try std.fmt.allocPrint(arena, "{s}/{s}", .{ std.mem.span(dir), &hex });
            try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
        }
    }
    return hex;
}

fn sameOutcome(a: Outcome, b: Outcome) bool {
    return switch (a) {
        .ok => |x| b == .ok and std.mem.eql(u8, x, b.ok),
        .ok_cli => |x| b == .ok_cli and std.mem.eql(u8, x.bytes, b.ok_cli.bytes),
        // The whole diagnostic, not only its last line: error order must not depend on the point.
        .refused => |x| b == .refused and std.mem.eql(u8, x.kind, b.refused.kind) and
            std.mem.eql(u8, x.diag, b.refused.diag) and
            std.mem.eql(u8, x.stdout, b.refused.stdout) and x.code == b.refused.code,
    };
}

fn describe(o: Outcome) []const u8 {
    return switch (o) {
        .ok, .ok_cli => "an answer",
        .refused => |x| x.kind,
    };
}

fn executeAt(
    run: *Run,
    arena: std.mem.Allocator,
    fixture: []const u8,
    c: Case,
    point: Point,
    out_path: []const u8,
) !Outcome {
    try requireRowRoute(point);
    if (point.row_route != null and c.cli == null) return error.RowRouteRequiresCli;
    if (point.page_cache) |want| try placeInPageCache(fixture, want);
    var at = c;
    if (point.jobs) |j| at.jobs = j;
    if (point.max_memory) |m| at.max_memory = if (m.len == 0) null else m;
    if (point.scan_all) |v| at.scan_all = v;
    if (c.cli) |args| return runCli(run, arena, fixture, at, point, args, out_path);
    // Here only the answer counts, or the file, and of a refusal its name and what it says.
    switch (try runCli(run, arena, fixture, at, point, try commandOf(arena, at), out_path)) {
        .ok_cli => |x| return .{ .ok = x.bytes },
        .ok => unreachable,
        .refused => |x| {
            var said = x;
            said.stdout = "";
            if (jsonField(arena, x.line, "message")) |message| {
                said.diag = message;
                said.line = lastLine(message);
            }
            return .{ .refused = said };
        },
    }
}

/// The arguments of a case that only says its SQL or its flags.
fn commandOf(arena: std.mem.Allocator, c: Case) ![]const []const u8 {
    var args: std.ArrayList([]const u8) = .empty;
    try args.append(arena, "query");
    if (c.sql) |sql| {
        try args.appendSlice(arena, &.{ "--query", sql });
    } else {
        try args.append(arena, "{path}");
        const q = c.query;
        for ([_]struct { []const u8, ?[]const u8 }{
            .{ "--aggregate", q.aggregate },
            .{ "--group-by", q.group_by },
            .{ "--column-order", q.column_order },
            .{ "--filter", q.filter },
            .{ "--select", q.select },
            .{ "--columns", if (q.columns) |names| try std.mem.join(arena, ",", names) else null },
            .{ "--codec", q.codec },
        }) |flag| if (flag[1]) |value| try args.appendSlice(arena, &.{ flag[0], value });
    }
    if (c.trust_stats) try args.append(arena, "--trust-stats");
    if (c.scan_all) try args.append(arena, "--scan-all");
    try args.appendSlice(arena, switch (c.emit) {
        .answer => &.{ "--format", "json" },
        .rows => &.{ "--format", "jsonl" },
        .answer_parquet, .rows_parquet, .copy => &.{ "-o", "{out}" },
    });
    // It names the error, which the words for people don't always do.
    try args.append(arena, "--summary=json");
    return args.items;
}

/// The CLI's outcome: stdout on exit 0, else a refusal whose kind is the `(ErrorName)` its message ends with.
fn runCli(
    run: *Run,
    arena: std.mem.Allocator,
    fixture: []const u8,
    c: Case,
    point: Point,
    args: []const []const u8,
    out_path: []const u8,
) !Outcome {
    // `{out}` is the written file; `{out.json}` the same with a suffix, for cases that name the extension.
    var target = out_path;
    for (args) |a| if (std.mem.indexOf(u8, a, "{out")) |at| {
        const end = std.mem.indexOfScalarPos(u8, a, at, '}') orelse return error.BadSubstitution;
        target = try std.mem.concat(arena, u8, &.{ out_path, a[at + 4 .. end] });
    };
    std.Io.Dir.cwd().deleteFile(run.io, target) catch {};
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.append(arena, run.zpq);
    // A raised limit follows the subcommand, ahead of anything else (a case's own `--max-expression-depth` wins by
    // coming later).
    if (run.max_expression_depth) |n| if (args.len > 0 and std.mem.eql(u8, args[0], "query")) {
        try argv.appendSlice(
            arena,
            &.{ "query", "--max-expression-depth", try std.fmt.allocPrint(arena, "{d}", .{n}) },
        );
    };
    for (args, 0..) |a, index| {
        if (index == 0 and run.max_expression_depth != null and std.mem.eql(u8, a, "query")) continue;
        var arg = try replace(arena, a, "{path}", fixture);
        if (std.mem.indexOf(u8, arg, "{out")) |at| {
            const end = std.mem.indexOfScalarPos(u8, arg, at, '}').?;
            arg = try std.mem.concat(arena, u8, &.{ arg[0..at], target, arg[end + 1 ..] });
        }
        try argv.append(arena, arg);
    }
    if (c.jobs) |j| try argv.appendSlice(arena, &.{ "-j", try std.fmt.allocPrint(arena, "{d}", .{j}) });
    if (c.max_memory) |m| try argv.appendSlice(arena, &.{ "--max-memory", m });
    // The child reads overrides from its environment, not from this process's bindings; `--force` wins.
    var env = try run.ctx.env.createMap(arena);
    for ([_]?std.json.ArrayHashMap([]const u8){ c.force, point.force }) |maybe| if (maybe) |forced| {
        var it = forced.map.iterator();
        while (it.next()) |e| try env.put(e.key_ptr.*, e.value_ptr.*);
    };
    var for_earlier = false;
    for (forcing.cli_overrides) |entry| {
        const at = std.mem.indexOfScalar(u8, entry, '=').?;
        try env.put(entry[0..at], entry[at + 1 ..]);
        if (!readByNew(entry[0..at])) for_earlier = true;
    }
    if (point.row_route == .old) try env.put("ZPQ_TOPN_GATHER", "0");
    // A switch for the whole run means the earlier engine if that alone reads it.
    if (for_earlier and !forcing.isForced(engine_switch)) try env.put(engine_switch, "today");
    run.counts.spawned += 1;
    const out = try oracle_mod.captureTimed(run.gpa, run.io, argv.items, &env, c.timeout_s);
    defer run.gpa.free(out.stdout);
    defer run.gpa.free(out.stderr);
    if (out.code == 0 and !out.signaled) {
        // A written file is part of the answer: every point must write the same bytes.
        const written = std.Io.Dir.cwd().readFileAlloc(run.io, target, arena, .limited(256 << 20)) catch "";
        return .{ .ok_cli = .{
            .bytes = try std.mem.concat(arena, u8, &.{ out.stdout, written }),
            .stdout = try arena.dupe(u8, out.stdout),
            .stderr = try arena.dupe(u8, out.stderr),
            .path = target,
        } };
    }
    const diag = try arena.dupe(u8, std.mem.trim(u8, out.stderr, " \t\r\n"));
    const line = if (std.mem.lastIndexOfScalar(u8, diag, '\n')) |at| diag[at + 1 ..] else diag;
    const kind: []const u8 = if (out.signaled or out.code >= 128)
        "signal"
    else if (out.code == oracle_mod.timed_out_code)
        "timeout"
    else if (jsonField(arena, diag, "code")) |code| code else named: {
        const fallback = try std.fmt.allocPrint(arena, "exit {d}", .{out.code});
        const open = std.mem.lastIndexOfScalar(u8, diag, '(') orelse break :named fallback;
        const close = std.mem.indexOfScalarPos(u8, diag, open, ')') orelse break :named fallback;
        const name = diag[open + 1 .. close];
        if (name.len == 0 or !std.ascii.isUpper(name[0])) break :named fallback;
        for (name) |ch| if (!std.ascii.isAlphanumeric(ch)) break :named fallback;
        break :named name;
    };
    const wrote = if (std.Io.Dir.cwd().access(run.io, target, .{})) |_| true else |_| false;
    return .{ .refused = .{
        .kind = if (moreThanOneError(diag)) "more on stderr than one JSON error" else kind,
        .line = line,
        .diag = diag,
        .stdout = try arena.dupe(u8, out.stdout),
        .wrote = wrote,
        .code = out.code,
    } };
}

fn requireRowRoute(point: Point) !void {
    if (point.row_route) |route| {
        const want = switch (route) {
            .old => "row_heap",
            .gather => "row_gather",
        };
        const paths = point.took orelse return error.RowRouteNeedsPathAssertion;
        for (paths) |path| if (std.mem.eql(u8, path, want)) return;
        return error.RowRouteNeedsPathAssertion;
    }
}

test "forced row routes require their own path assertion" {
    try std.testing.expectError(error.RowRouteNeedsPathAssertion, requireRowRoute(.{ .row_route = .old }));
    try requireRowRoute(.{ .row_route = .old, .took = &.{"row_heap"} });
}

/// Whether stderr has a JSON error for a program to read, and a second one or a line for people beside it.
fn moreThanOneError(diag: []const u8) bool {
    var for_programs: usize = 0;
    var for_people = false;
    var lines = std.mem.tokenizeScalar(u8, diag, '\n');
    while (lines.next()) |line| {
        for_programs += @intFromBool(std.mem.startsWith(u8, line, "{\"type\":\"error\""));
        for_people = for_people or std.mem.startsWith(u8, line, "zpq ");
    }
    return for_programs > 1 or (for_programs == 1 and for_people);
}

test moreThanOneError {
    const one = "{\"type\":\"error\",\"ok\":false,\"code\":\"DivisionByZero\",\"message\":\"division by zero\"}";
    try std.testing.expect(!moreThanOneError(one));
    try std.testing.expect(!moreThanOneError("a mark of a test\n" ++ one));
    try std.testing.expect(moreThanOneError(one ++ "\n" ++ one));
    try std.testing.expect(moreThanOneError("zpq query: division by zero\n" ++ one));
    try std.testing.expect(!moreThanOneError("zpq query: division by zero"));
}

/// A text field of the `--summary=json` record that is the last line on stderr, when there is one.
fn jsonField(arena: std.mem.Allocator, diag: []const u8, name: []const u8) ?[]const u8 {
    const line = lastLine(diag);
    if (line.len == 0 or line[0] != '{') return null;
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, line, .{}) catch return null;
    if (v != .object) return null;
    const field = v.object.get(name) orelse return null;
    return if (field == .string) field.string else null;
}

fn lastLine(text: []const u8) []const u8 {
    const t = std.mem.trim(u8, text, " \t\r\n");
    return if (std.mem.lastIndexOfScalar(u8, t, '\n')) |at| std.mem.trim(u8, t[at + 1 ..], " \t\r\n") else t;
}

fn memoryOf(c: Case) !?usize {
    const text = c.max_memory orelse return null;
    return try zpq.core.system.parseSizeString(text);
}

/// The case on today's engine in this process, for `--parity-case` alone: it also wants to know what the engine did.
fn execute(
    run: *Run,
    arena: std.mem.Allocator,
    fixture: []const u8,
    c: Case,
    out_path: []const u8,
    diag: *zpq.core.diag.Diag,
) ![]const u8 {
    const gpa = run.gpa;
    const ctx = run.ctx.*;
    const jobs = c.jobs orelse 0;
    const mem = try memoryOf(c);
    std.Io.Dir.cwd().deleteFile(run.io, out_path) catch {};
    if (c.sql) |sql| {
        // A diagnostic can borrow the plan's input name until executeAt renders it in the same case arena.
        const pq = try parseCaseSql(arena, sql, run.max_expression_depth);
        const inputs = try expandInputs(arena, ctx, pq.table_name);
        var args: engine.QueryArgs = .{
            .inputs = inputs,
            .plan_source = try engine.meaning_plan.sqlSource(arena, pq.syntax.?, pq.result_order),
            .filter = pq.filter_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .row_order = .of(pq.result_order),
            .parallelism = jobs,
            .trust_stats = c.trust_stats,
            .scan_all = c.scan_all,
            .diag = diag,
        };
        if (mem) |n| {
            args.max_memory = n;
            args.max_memory_explicit = n;
        }
        switch (c.emit) {
            .answer => return answerText(gpa, arena, ctx, args),
            .answer_parquet => {
                args.output = out_path;
                args.typed_answer = true;
                var result = try forcing.runQuery(ctx, args);
                result.deinit(gpa);
                return readOut(run, arena, out_path);
            },
            .rows, .rows_parquet => {
                if (mem == null) args.max_memory = 512 * 1024 * 1024;
                const fd = try zpq.local_fs.createFile(out_path);
                defer zpq.local_fs.close(fd);
                const limit: ?usize = if (pq.result_order.limit) |n| @intCast(n) else null;
                _ = try forcing.runPrintTo(
                    ctx,
                    args,
                    if (c.emit == .rows) .jsonl else .parquet,
                    limit,
                    fd,
                    @intCast(pq.result_order.offset),
                );
                return readOut(run, arena, out_path);
            },
            else => return error.BadEmit,
        }
    }
    const q = c.query;
    var plan_source: @FieldType(engine.QueryArgs, "plan_source") = null;
    if (q.aggregate != null or q.group_by != null) {
        const parsed = try arena.create(zpq.core.meaning.ParsedQuery);
        parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(arena, .{
            .aggregate = q.aggregate,
            .group_by = q.group_by,
            .filter = q.filter,
            .column_order = q.column_order,
            .rules = zpq.core.meaning.Rules.flags,
        });
        plan_source = engine.meaning_plan.source(parsed);
    }
    var args: engine.QueryArgs = .{
        .inputs = try arena.dupe([]const u8, &.{fixture}),
        .plan_source = plan_source,
        .filter = q.filter,
        .columns = q.columns,
        .select = q.select,
        .codec = if (q.codec) |name| try parseCodec(name) else null,
        .parallelism = jobs,
        .trust_stats = c.trust_stats,
        .scan_all = c.scan_all,
        .diag = diag,
    };
    if (mem) |n| {
        args.max_memory = n;
        args.max_memory_explicit = n;
    }
    switch (c.emit) {
        .answer => return aggregateText(gpa, arena, ctx, args),
        .answer_parquet, .copy => {
            args.output = out_path;
            args.typed_answer = c.emit == .answer_parquet;
            var result = try forcing.runQuery(ctx, args);
            result.deinit(gpa);
            return readOut(run, arena, out_path);
        },
        .rows => {
            const fd = try zpq.local_fs.createFile(out_path);
            defer zpq.local_fs.close(fd);
            _ = try forcing.runPrintTo(ctx, args, .jsonl, null, fd, 0);
            return readOut(run, arena, out_path);
        },
        else => return error.BadEmit,
    }
}

fn readOut(run: *Run, arena: std.mem.Allocator, path: []const u8) ![]const u8 {
    return std.Io.Dir.cwd().readFileAlloc(run.io, path, arena, .limited(256 << 20));
}

fn answerText(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    ctx: engine.Context,
    base: engine.QueryArgs,
) ![]const u8 {
    var text: std.Io.Writer.Allocating = .init(gpa);
    defer text.deinit();
    var args = base;
    args.text_output = .{ .format = .json, .sink = &text.writer };
    var result = forcing.runQuery(ctx, args) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    defer result.deinit(gpa);
    if (result != .aggregate) return error.NotAggregate;
    return arena.dupe(u8, text.written());
}

/// The JSON text of a query-form aggregate, as the CLI prints it.
fn aggregateText(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    ctx: engine.Context,
    args: engine.QueryArgs,
) ![]const u8 {
    var result = try forcing.runQuery(ctx, args);
    defer result.deinit(gpa);
    const answer = switch (result) {
        .aggregate => |*ar| ar,
        .write => return error.NotAggregate,
    };
    const n: usize = if (answer.output.group_rows) |groups| groups.len else if (answer.output.no_row) 0 else 1;
    var text: std.Io.Writer.Allocating = .init(arena);
    try engine.writeAggregateText(&text.writer, answer.output, answer.text_kinds, answer.answer_types, n, .json);
    return text.written();
}

fn expandInputs(arena: std.mem.Allocator, ctx: engine.Context, pattern: []const u8) ![]const []const u8 {
    return zpq.frontend.expandGlob(arena, ctx.io, pattern, ctx.env, null, check_report);
}

fn parseCaseSql(
    arena: std.mem.Allocator,
    sql: []const u8,
    max_expression_depth: ?u32,
) !zpq.core.expr.sql_parser.ParsedQuery {
    var schemas: engine.join.LocalSchemas = .{ .arena = arena };
    defer schemas.deinit();
    // The CLI's own refusal, flag and all: what the user of the CLI reads.
    const admit: zpq.core.expr.sql_parser.Admit = .{
        .limits = .{ .max_expression_depth = max_expression_depth orelse zpq.core.limits.default.max_expression_depth },
        .knob = .flag,
    };
    return (try zpq.core.expr.sql_parser.parseSqlJoinPlanRoot(arena, sql, .{
        .ctx = &schemas,
        .footer = engine.join.LocalSchemas.footer,
    }, null, admit)) orelse try zpq.core.expr.sql_parser.parseSqlPlanWith(arena, sql, admit);
}

/// `{data}` is the external data root; without `--data` a case that needs it fails rather than skips.
fn dataPath(run: *Run, arena: std.mem.Allocator, raw: []const u8) ![]const u8 {
    if (std.mem.indexOf(u8, raw, "{data}") == null) return raw;
    return replace(arena, raw, "{data}", run.data orelse return error.NoDataRoot);
}

/// `{path}` is the case's fixture and `{fixture:NAME}` any fixture of the file.
fn substitute(
    arena: std.mem.Allocator,
    text: []const u8,
    fixture: []const u8,
    fixtures: std.StringHashMap([]const u8),
) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var rest = try replace(arena, text, "{path}", fixture);
    while (std.mem.indexOf(u8, rest, "{fixture:")) |at| {
        const end = std.mem.indexOfScalarPos(u8, rest, at, '}') orelse return error.BadSubstitution;
        try out.appendSlice(arena, rest[0..at]);
        try out.appendSlice(arena, fixtures.get(rest[at + 9 .. end]) orelse return error.MissingFixture);
        rest = rest[end + 1 ..];
    }
    try out.appendSlice(arena, rest);
    return out.items;
}

fn parseCodec(name: []const u8) !zpq.core.schema.CompressionCodec {
    const eq = std.ascii.eqlIgnoreCase;
    if (eq(name, "zstd")) return .ZSTD;
    if (eq(name, "snappy")) return .SNAPPY;
    if (eq(name, "gzip")) return .GZIP;
    if (eq(name, "uncompressed")) return .UNCOMPRESSED;
    if (eq(name, "lz4") or eq(name, "lz4_raw")) return .LZ4_RAW;
    return error.BadCodec;
}

/// Path-parity mode: write the case's JSON and Parquet answers and their execution proofs into the work directory.
fn runParity(
    run: *Run,
    arena: std.mem.Allocator,
    fixtures: std.StringHashMap([]const u8),
    fixture: []const u8,
    file: File,
    raw: Case,
) !void {
    var c = raw;
    c.sql = try substitute(arena, c.sql orelse return error.MissingSql, fixture, fixtures);
    const json_path = try std.fmt.allocPrint(arena, "{s}/parity.json", .{run.work});
    const parquet_path = try std.fmt.allocPrint(arena, "{s}/parity.parquet", .{run.work});
    var at = c;
    at.jobs = c.jobs orelse 16;
    if (c.axes != null) {
        const points = try pointsOf(arena, file, c);
        if (points[0].jobs) |j| at.jobs = j;
    }
    const parsed = try parseCaseSql(arena, c.sql.?, run.max_expression_depth);
    const aggregate = parsed.aggregate_str != null or parsed.group_by_str != null;
    var bound: std.ArrayList(forcing.Binding) = .empty;
    defer while (bound.pop()) |binding| {
        var b = binding;
        b.deinit();
    };
    if (c.force) |env| {
        var it = env.map.iterator();
        while (it.next()) |e| {
            const name = try arena.dupeSentinel(u8, e.key_ptr.*, 0);
            if (!forcing.isForced(name)) try bound.append(
                arena,
                try forcing.bind(run.gpa, run.ctx, name, e.value_ptr.*),
            );
        }
    }
    at.emit = if (aggregate) .answer else .rows;
    forcing.deinit(run.gpa);
    diag_len = 0;
    var diag: zpq.core.diag.Diag = .{};
    if (execute(run, arena, fixture, at, json_path, &diag)) |bytes| {
        if (aggregate) try std.Io.Dir.cwd().writeFile(run.io, .{ .sub_path = json_path, .data = bytes });
    } else |err| {
        if (std.Io.Dir.cwd().statFile(run.io, json_path, .{})) |st| {
            if (st.size == 0) std.Io.Dir.cwd().deleteFile(run.io, json_path) catch {};
        } else |_| {}
        if (diag_len == 0) zpq.frontend.queryError(check_report, err, &diag);
        try forcing.recordError(run.gpa, @errorName(err), diagText());
    }
    const json_proof = try std.json.Stringify.valueAlloc(arena, forcing.last_proof, .{});
    try std.Io.Dir.cwd().writeFile(
        run.io,
        .{ .sub_path = try std.fmt.allocPrint(
            arena,
            "{s}/parity-json-proof.json",
            .{run.work},
        ), .data = json_proof },
    );
    at.emit = if (aggregate) .answer_parquet else .rows_parquet;
    forcing.deinit(run.gpa);
    diag_len = 0;
    diag = .{};
    if (execute(run, arena, fixture, at, parquet_path, &diag)) |_| {} else |err| {
        if (std.Io.Dir.cwd().statFile(run.io, parquet_path, .{})) |st| {
            if (st.size == 0) std.Io.Dir.cwd().deleteFile(run.io, parquet_path) catch {};
        } else |_| {}
        if (diag_len == 0) zpq.frontend.queryError(check_report, err, &diag);
        try forcing.recordError(run.gpa, @errorName(err), diagText());
    }
    const proof = try std.json.Stringify.valueAlloc(arena, .{ .case_id = c.id, .fixture = fixture, .parquet = forcing.last_proof }, .{});
    try std.Io.Dir.cwd().writeFile(
        run.io,
        .{ .sub_path = try std.fmt.allocPrint(
            arena,
            "{s}/parity-proof.json",
            .{run.work},
        ), .data = proof },
    );
}

// ---- self-test: a runner that passes wrong answers is the worst bug, so each guard is exercised here

const self_fixture =
    \\"fixtures": [{"name": "main",
    \\ "copy": "COPY (SELECT * FROM (VALUES (1), (2), (2), (NULL)) t(id)) TO '{path}' (FORMAT PARQUET)"}],
    \\ "schema": ["id"]
;

/// One row of the types a lossy cast changes: a fraction, a scale the query's DECIMAL cuts, a time of day.
const self_typed_fixture =
    \\"fixtures": [{"name": "typed",
    \\ "copy": "COPY (SELECT 1.4::DOUBLE v, 1.004::DECIMAL(5,3) d, TIMESTAMP '2024-01-01 12:00:00' ts) TO '{path}'"}],
    \\ "schema": ["v", "d", "ts"]
;

const self_narrow_fixture =
    \\"fixtures": [{"name": "narrow",
    \\ "copy": "COPY (SELECT 1::TINYINT AS n, 1.4::FLOAT AS f) TO '{path}'"}],
    \\ "schema": ["n", "f"]
;

const self_review_fixture =
    \\"fixtures": [
    \\ {"name": "decs", "copy": "COPY (SELECT * FROM (VALUES (1, 'A', 'B', 1.004::DECIMAL(5,3)), (1, 'B', 'A', 2.004::DECIMAL(5,3))) t(k, g, g_swap, d)) TO '{path}'"},
    \\ {"name": "bigdec", "copy": "COPY (SELECT 9007199254740993::DECIMAL(18,0) AS a) TO '{path}'"}
    \\]
;

const SelfCounts = struct { failed: usize, matched: usize, refusals: usize };

fn selfCase(run: *Run, arena: std.mem.Allocator, extra: []const u8, cases: []const u8) !SelfCounts {
    return selfCaseOver(run, arena, self_fixture, extra, cases);
}

fn selfCaseOver(
    run: *Run,
    arena: std.mem.Allocator,
    fixture: []const u8,
    extra: []const u8,
    cases: []const u8,
) !SelfCounts {
    const text = try std.fmt.allocPrint(arena, "{{{s}{s}, \"cases\": [{s}]}}", .{ fixture, extra, cases });
    const file = try loadFile(arena, text);
    const before = run.counts;
    const fixtures = try prepareFixtures(run, arena, file, "self");
    for (file.cases) |c| try runCase(run, arena, file, "self", fixtures, c);
    return .{
        .failed = run.counts.failed - before.failed,
        .matched = run.counts.matched - before.matched,
        .refusals = run.counts.refusals - before.refusals,
    };
}

fn selfTest(run: *Run, arena: std.mem.Allocator) !void {
    var problems: usize = 0;
    const expect = struct {
        fn ok(cond: bool, what: []const u8, n: *usize) void {
            if (!cond) {
                std.debug.print("SELF-TEST FAIL: {s}\n", .{what});
                n.* += 1;
            }
        }
    }.ok;
    expect(std.meta.isError(checkStems(arena, &.{"a/foo-bar.json"})), "a case file name with '-' is refused", &problems);
    expect(std.meta.isError(checkStems(arena, &.{ "a/same.json", "b/same.json" })), "two case files with one name are refused", &problems);
    expect(!std.meta.isError(checkStems(arena, &.{ "a/foo.json", "a/bar.json" })), "distinct plain names are accepted", &problems);
    // A glob fixture reaches only its own file's fixtures: a stale file another file left under the same position or
    // name does not match, whatever order the files run in.
    const glob_file = try loadFile(arena, "{\"fixtures\": [{\"name\": \"g\", \"glob\": \"t_*.parquet\"}], \"cases\": [{\"id\": \"glob\", \"same\": \"only its fixtures are read\"}]}");
    const own = (try prepareFixtures(run, arena, glob_file, "alpha")).get("g").?;
    const stale = try std.fmt.allocPrint(arena, "{s}/beta-t_us.parquet", .{run.work});
    expect(!std.mem.startsWith(u8, stale, own[0..std.mem.indexOfScalar(u8, own, '*').?]), "a glob fixture ignores another file's stale files", &problems);
    expect((try selfCase(run, arena, "", "{\"id\":\"row-path\",\"cli\":[\"query\",\"--query\",\"SELECT id FROM '{path}' ORDER BY id LIMIT 1\",\"--summary=json\"]," ++
        "\"axes\":[{\"row_route\":\"old\",\"took\":[\"row_heap\"]},{\"took\":[\"row_full\"]}]," ++
        "\"same\":\"per-point path check\"}")).failed == 2, "each comparison point asserts its own path", &problems);
    // Extra, missing, changed, duplicate and NULL rows fail; equal rows pass.
    for ([_][]const u8{ "id = 1", "id IS NOT NULL", "id <> 2", "id IS NULL" }) |where| {
        const c =
            try std.fmt.allocPrint(
                arena,
                "{{\"id\": \"extra\", \"emit\": \"copy\", \"oracle\": {{\"compare\": \"except\", \"where\": " ++
                    "\"{s}\"}}}}",
                .{where},
            );
        expect(
            (try selfCase(run, arena, "", c)).failed == 1,
            "an oracle with fewer rows than zpq's copy must fail",
            &problems,
        );
    }
    expect((try selfCase(
        run,
        arena,
        "",
        "{\"id\": \"missing\", \"emit\": \"copy\", \"query\": {\"filter\": \"id = 1\"}, \"oracle\": {\"compare\": " ++
            "\"except\"}}",
    )).failed == 1, "missing rows must fail", &problems);
    expect((try selfCase(
        run,
        arena,
        "",
        "{\"id\": \"equal\", \"emit\": \"copy\", \"oracle\": {\"compare\": \"except\"}}",
    )).matched == 1, "equal rows must pass", &problems);
    // A wrong aggregate value fails under every answer mode.
    const wrong = [_][]const u8{
        "{\"id\": \"agg\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"oracle\": {\"compare\": \"agg\", " ++
            "\"sql\": \"SELECT sum(id) + 1 FROM '{path}'\"}}",
        "{\"id\": \"null\", \"query\": {\"aggregate\": \"sum(id) AS s\", \"filter\": \"id > 5\"}, \"oracle\": " ++
            "{\"compare\": \"agg\", \"sql\": \"SELECT 0\"}}",
        "{\"id\": \"group\", \"sql\": \"SELECT id, count(*) AS c FROM '{path}' GROUP BY id\", \"oracle\": " ++
            "{\"compare\": \"group\", \"sql\": \"SELECT id, count(*) + (id = 2)::INT AS c FROM '{path}' GROUP BY " ++
            "id\"}}",
        "{\"id\": \"ordered\", \"sql\": \"SELECT id FROM '{path}' WHERE id > 0 ORDER BY id\", \"emit\": \"rows\", " ++
            "\"oracle\": {\"compare\": \"ordered\", \"sql\": \"SELECT id FROM '{path}' WHERE id > 0 ORDER BY id " ++
            "DESC\"}}",
    };
    for (wrong) |c| expect((try selfCase(run, arena, "", c)).failed == 1, "a wrong value must fail", &problems);
    // A refusal passes only as declared, with its exact kind.
    // A column on LIKE's value side refuses as BadValue (`id = id` and IN/BETWEEN compare two expressions now).
    const sql = "SELECT count(*) AS c, sum(id) AS s FROM '{path}' WHERE id LIKE id";
    const declared =
        try std.fmt.allocPrint(
            arena,
            "{{\"id\": \"refuse\", \"sql\": \"{s}\", \"axes\": [{{\"jobs\": 1}}, " ++
                "{{\"jobs\": 4}}], \"refuse\": {{\"error\": \"BadValue\"}}}}",
            .{sql},
        );
    const r = try selfCase(run, arena, "", declared);
    expect(r.failed == 0 and r.refusals == 2, "a declared refusal passes and counts at each point", &problems);
    const undeclared =
        try std.fmt.allocPrint(
            arena,
            "{{\"id\": \"refuse\", \"sql\": \"{s}\", \"oracle\": {{\"compare\": \"agg\", " ++
                "\"sql\": \"{s}\"}}}}",
            .{ sql, sql },
        );
    expect((try selfCase(run, arena, "", undeclared)).failed == 1, "an undeclared refusal fails", &problems);
    const other =
        try std.fmt.allocPrint(
            arena,
            "{{\"id\": \"refuse\", \"sql\": \"{s}\", \"refuse\": {{\"error\": " ++
                "\"BadOperator\"}}}}",
            .{sql},
        );
    expect((try selfCase(run, arena, "", other)).failed == 1, "a refusal of another kind fails", &problems);
    expect((try selfCase(
        run,
        arena,
        "",
        "{\"id\": \"answered\", \"sql\": \"SELECT count(*) AS c, sum(id) AS s FROM '{path}'\", " ++
            "\"refuse\": {\"error\": \"BadValue\"}}",
    )).failed == 1, "an answer where a refusal is declared fails", &problems);
    // Points that disagree fail, whichever of them is right.
    expect((try selfCase(
        run,
        arena,
        "",
        "{\"id\": \"points\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"axes\": [{}, {\"max_memory\": " ++
            "\"not-a-size\"}], \"oracle\": {\"compare\": \"agg\", \"sql\": \"SELECT sum(id) FROM '{path}'\"}}",
    )).failed == 2, "points with different outcomes fail", &problems);
    // A LIMIT through tied rows may pick any of them, never a row DuckDB's whole answer lacks.
    const tied = "{\"id\": \"tied\", \"sql\": \"SELECT id, 1 AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k LIMIT 1\", " ++
        "\"emit\": \"rows\", \"oracle\": {\"compare\": \"tied_rows\", \"sql\": \"";
    expect((try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ tied, "SELECT id, 1 AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k, id DESC LIMIT 1\"}}" }))).failed == 0, "another of the tied rows passes", &problems);
    expect((try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ tied, "SELECT id + 10 AS id, 1 AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k LIMIT 1\"}}" }))).failed == 1, "a row outside the whole answer fails", &problems);
    // A tied cut never prints a row more often than the whole answer holds it, nor moves the ranks.
    const twice = "{\"id\": \"twice\", \"sql\": \"SELECT id FROM '{path}' WHERE id = 2\", \"emit\": \"rows\", " ++
        "\"oracle\": {\"compare\": \"tied_rows\", \"sql\": \"SELECT DISTINCT id FROM '{path}' WHERE id IS NOT NULL " ++
        "LIMIT 2\"}}";
    expect(
        (try selfCase(run, arena, "", twice)).failed == 1,
        "a row printed more often than the answer has it fails",
        &problems,
    );
    const ranked = "{\"id\": \"ranks\", \"sql\": \"SELECT id, count(*) AS c FROM '{path}' WHERE id IS NOT NULL " ++
        "GROUP BY id ORDER BY c LIMIT 2\", \"oracle\": {\"compare\": \"tied_rows\", \"sql\": \"SELECT id, " ++
        "count(*) AS c FROM '{path}' WHERE id IS NOT NULL GROUP BY id ORDER BY c DESC LIMIT 2\"";
    expect(
        (try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ ranked, "}}" }))).failed == 0,
        "rows in another order pass without ranks",
        &problems,
    );
    expect(
        (try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ ranked, ", \"ranks\": [1]}}" }))).failed == 1,
        "rows out of rank order fail",
        &problems,
    );
    // A written file holds exactly the query's rows, NULLs included.
    const written = "{\"id\": \"written\", \"emit\": \"copy\", \"oracle\": {\"compare\": \"written_sql\", " ++
        "\"sql\": \"SELECT * FROM '{path}'";
    const lacking = try std.mem.concat(arena, u8, &.{ written, " WHERE id IS NOT NULL\"}}" });
    expect(
        (try selfCase(run, arena, "", lacking)).failed == 1,
        "a written file with a row the query lacks fails",
        &problems,
    );
    expect(
        (try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ written, "\"}}" }))).matched == 1,
        "a written file of the query's rows passes",
        &problems,
    );
    // Hashed values compare only through casts that lose nothing: a fraction rounded to an integer, a scale cut and
    // a time of day dropped all fail by their column, while the same values and lossless widenings pass (P1-7).
    const hashed = struct {
        fn case(a: std.mem.Allocator, select: []const u8) ![]const u8 {
            return std.fmt.allocPrint(a, "{{\"id\": \"hash\", \"fixture\": \"typed\", \"emit\": \"copy\", " ++
                "\"oracle\": {{\"compare\": \"written_hash\", \"sql\": \"SELECT {s}\"}}}}", .{select});
        }
    }.case;
    const exact = "1.4::DOUBLE AS v, 1.004::DECIMAL(5,3) AS d, TIMESTAMP '2024-01-01 12:00:00' AS ts";
    for ([_][]const u8{
        exact,
        "1.4::DOUBLE AS v, 1.004::DECIMAL(10,3) AS d, TIMESTAMP_NS '2024-01-01 12:00:00' AS ts",
    }) |select| expect(
        (try selfCaseOver(run, arena, self_typed_fixture, "", try hashed(arena, select))).matched == 1,
        "hashed values of the query's types, or wider ones, pass",
        &problems,
    );
    for ([_][]const u8{
        "1::BIGINT AS v, 1.004::DECIMAL(5,3) AS d, TIMESTAMP '2024-01-01 12:00:00' AS ts",
        "1.4::DOUBLE AS v, 1.00::DECIMAL(4,2) AS d, TIMESTAMP '2024-01-01 12:00:00' AS ts",
        "1.4::DOUBLE AS v, 1.004::DECIMAL(5,3) AS d, DATE '2024-01-01' AS ts",
        "1.4::DOUBLE AS v, 1.005::DECIMAL(5,3) AS d, TIMESTAMP '2024-01-01 12:00:00' AS ts",
    }) |select| expect(
        (try selfCaseOver(run, arena, self_typed_fixture, "", try hashed(arena, select))).failed == 1,
        "a hashed value cast with loss, or a different value, fails",
        &problems,
    );
    // A second front door must give the same bytes.
    const twin =
        "{\"id\": \"same-as\", \"cli\": [\"query\", \"{path}\", \"--aggregate\", \"count(*) AS n\"], \"same\": " ++
        "\"x\", \"same_as\": [\"query\", \"{path}\", \"--aggregate\", \"";
    expect(
        (try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ twin, "count(*) AS n\"]}" }))).failed == 0,
        "an identical second command passes",
        &problems,
    );
    expect(
        (try selfCase(run, arena, "", try std.mem.concat(arena, u8, &.{ twin, "sum(id) AS n\"]}" }))).failed == 1,
        "a second command with other bytes fails",
        &problems,
    );
    // A case with no expectation, two of them, an empty one, an empty file, a misspelled field, or a misspelled
    // mode is never a pass.
    const rejected = [_][]const u8{
        "{\"id\": \"nothing\", \"query\": {\"aggregate\": \"sum(id) AS s\"}}",
        "{\"id\": \"safe+oracle\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"safe\": " ++
            "[\"ExceededMemoryBudget\"], \"oracle\": {\"compare\": \"agg\", \"sql\": \"SELECT 6\"}}",
        "{\"id\": \"same+oracle\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"same\": \"x\", \"oracle\": " ++
            "{\"compare\": \"agg\", \"sql\": \"SELECT 6\"}}",
        "{\"id\": \"empty-same\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"same\": \"\"}",
        "{\"id\": \"empty-safe\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"safe\": []}",
        "",
    };
    for (rejected) |c| expect(
        if (selfCase(run, arena, "", c)) |_| false else |_| true,
        "an ambiguous, empty or missing expectation is rejected at load",
        &problems,
    );
    expect(
        if (selfCase(run, arena, "", "{\"id\": \"typo\", \"orcale\": {}}")) |_| false else |_| true,
        "an unknown field is rejected",
        &problems,
    );
    expect((try selfCase(
        run,
        arena,
        "",
        "{\"id\": \"mode\", \"query\": {\"aggregate\": \"sum(id) AS s\"}, \"oracle\": {\"compare\": \"agregate\"}}",
    )).failed == 1, "an unknown compare mode fails", &problems);
    // One answer mode. A bad comparison fails, and a real tie passes. These are the judge, not a data suite.
    const AnswerCase = struct { json: []const u8, typed: bool = false, narrow: bool = false, review: bool = false, fail: bool, note: []const u8 };
    const answer_cases = [_]AnswerCase{
        .{ .json = "{\"id\":\"nulls\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT NULL::INTEGER AS v FROM '{path}' WHERE id IS NULL\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT ''::VARCHAR AS v\"}}", .fail = true, .note = "NULL against an empty string fails" },
        .{ .json = "{\"id\":\"nulls\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT NULL::INTEGER AS v FROM '{path}' WHERE id IS NULL\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 'NULL'::VARCHAR AS v\"}}", .fail = true, .note = "NULL against the text NULL fails" },
        .{ .json = "{\"id\":\"nulls\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT NULL::INTEGER AS v FROM '{path}' WHERE id IS NULL\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT NULL::BIGINT AS v\"}}", .fail = false, .note = "NULL against NULL passes" },
        .{ .json = "{\"id\":\"billion\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1000000000::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1000000001::BIGINT AS n\"}}", .fail = true, .note = "1000000000 against 1000000001 fails" },
        .{ .json = "{\"id\":\"billion\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1000000000::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1000000000::BIGINT AS n\"}}", .fail = false, .note = "the same integer passes" },
        .{ .json = "{\"id\":\"dec\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT d FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1.005::DECIMAL(5,3) AS d\"}}", .typed = true, .fail = true, .note = "a DECIMAL off by one in the last place fails" },
        .{ .json = "{\"id\":\"dec\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT d FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1.004::DECIMAL(5,3) AS d\"}}", .typed = true, .fail = false, .note = "the same DECIMAL passes" },
        .{ .json = "{\"id\":\"mean\",\"fixture\":\"typed\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT avg(d) AS a, avg(d) AS b, avg(d) AS c, min(d) AS m FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT avg(d) AS a, avg(d) AS b, avg(d) AS c, min(d) AS m FROM '{path}'\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"},{\"column\":\"b\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"},{\"column\":\"c\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .typed = true, .fail = false, .note = "three DECIMAL averages match DuckDB rounded to the written scale" },
        .{ .json = "{\"id\":\"mean\",\"fixture\":\"typed\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT avg(d) AS a FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT avg(d) AS a FROM '{path}'\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,2)\",\"why\":\"decimal average\"}]}}", .typed = true, .fail = true, .note = "a DECIMAL average accepted at another scale fails" },
        .{ .json = "{\"id\":\"swap-mean\",\"fixture\":\"decs\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT g_swap AS g, avg(d) AS a FROM '{path}' GROUP BY g_swap ORDER BY g_swap DESC\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT g, avg(d) AS a FROM '{path}' GROUP BY g\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .review = true, .fail = true, .note = "swapped group averages fail" },
        .{ .json = "{\"id\":\"swap-tie\",\"fixture\":\"decs\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT k, g_swap AS g, avg(d) AS a FROM '{path}' GROUP BY k, g_swap ORDER BY k, g_swap DESC\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"sql\":\"SELECT k, g, avg(d) AS a FROM '{path}' GROUP BY k, g ORDER BY k, g ASC\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .review = true, .fail = true, .note = "swapped averages inside a tie fail" },
        .{ .json = "{\"id\":\"mean-move\",\"fixture\":\"decs\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT g, avg(d) AS a FROM '{path}' GROUP BY g ORDER BY g DESC\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT g, avg(d) AS a FROM '{path}' GROUP BY g\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .review = true, .fail = false, .note = "a DECIMAL average still matches after its group moves" },
        .{ .json = "{\"id\":\"mean-by\",\"fixture\":\"decs\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT g, avg(d) AS a FROM '{path}' GROUP BY g ORDER BY a ASC\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"a\"}],\"sql\":\"SELECT g, avg(d) AS a FROM '{path}' GROUP BY g ORDER BY a ASC\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .review = true, .fail = false, .note = "ordering by a DECIMAL average matches the rounded value" },
        .{ .json = "{\"id\":\"mean-cut\",\"fixture\":\"decs\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT k, g, avg(d) AS a FROM '{path}' GROUP BY k, g ORDER BY k, g DESC LIMIT 1\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"whole\":\"SELECT k, g, avg(d) AS a FROM '{path}' GROUP BY k, g ORDER BY k\",\"sql\":\"SELECT k, g, avg(d) AS a FROM '{path}' GROUP BY k, g ORDER BY k, g ASC LIMIT 1\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(9,7)\",\"why\":\"decimal average\"}]}}", .review = true, .fail = false, .note = "a tied LIMIT cut may take the other group's average" },
        .{ .json = "{\"id\":\"lossy\",\"fixture\":\"bigdec\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT a FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 9007199254740992.0::DOUBLE AS a\",\"accept\":[{\"column\":\"a\",\"duck\":\"DOUBLE\",\"written\":\"DECIMAL(18,0)\",\"why\":\"test implicit cast\"}]}}", .review = true, .fail = true, .note = "casting DOUBLE to the written DECIMAL does not hide a different integer" },
        .{ .json = "{\"id\":\"dup-name\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS x, id AS x_1 FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS x, 1::INTEGER AS x\"}}", .fail = true, .note = "a second column named x is not the same as x_1" },
        .{ .json = "{\"id\":\"bad-pair\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::SMALLINT AS n\",\"accept\":[{\"column\":\"n\",\"duck\":\"SMALLINT\",\"written\":\"BIGINT\",\"why\":\"width\"}]}}", .fail = true, .note = "an accepted difference other than DOUBLE against DECIMAL, or HUGEINT or INTEGER against BIGINT, fails" },
        .{ .json = "{\"id\":\"int-ok\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\",\"accept\":[{\"column\":\"n\",\"duck\":\"INTEGER\",\"written\":\"BIGINT\",\"why\":\"width\"}]}}", .fail = false, .note = "an integer literal written BIGINT matches" },
        .{ .json = "{\"id\":\"int-chg\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 2::INTEGER AS n\",\"accept\":[{\"column\":\"n\",\"duck\":\"INTEGER\",\"written\":\"BIGINT\",\"why\":\"width\"}]}}", .fail = true, .note = "a changed BIGINT literal value fails" },
        .{ .json = "{\"id\":\"count-pos\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT count(*) FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT count(*) FROM '{path}'\"}}", .fail = false, .note = "an unaliased count(*) matches by position" },
        .{ .json = "{\"id\":\"count-pos\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT count(*) FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 0::BIGINT\"}}", .fail = true, .note = "a wrong value in an unaliased count(*) fails" },
        .{ .json = "{\"id\":\"alias\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT count(*) AS n FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT count(*) AS c FROM '{path}'\"}}", .fail = true, .note = "a wrong alias name fails" },
        .{ .json = "{\"id\":\"sum-chg\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT sum(id) AS s FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT sum(id) + 1 AS s FROM '{path}'\",\"accept\":[{\"column\":\"s\",\"duck\":\"HUGEINT\",\"written\":\"BIGINT\",\"why\":\"integer sum\"}]}}", .fail = true, .note = "a changed BIGINT sum value fails" },
        .{ .json = "{\"id\":\"sum-ok\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT sum(id) AS s FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT sum(id) AS s FROM '{path}'\",\"accept\":[{\"column\":\"s\",\"duck\":\"HUGEINT\",\"written\":\"BIGINT\",\"why\":\"integer sum\"}]}}", .fail = false, .note = "a HUGEINT sum cast to BIGINT matches" },
        .{ .json = "{\"id\":\"sum-fit\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1::BIGINT AS s FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 9223372036854775808::HUGEINT AS s\",\"accept\":[{\"column\":\"s\",\"duck\":\"HUGEINT\",\"written\":\"BIGINT\",\"why\":\"integer sum\"}]}}", .fail = true, .note = "a HUGEINT that does not fit in BIGINT fails" },
        .{ .json = "{\"id\":\"typed-skip\",\"sql\":\"SELECT id FROM '{path}' WHERE id = 1\",\"emit\":\"rows_parquet\",\"typed\":{\"compare\":\"bogus_mode_never_run\"},\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS id\"}}", .fail = true, .note = "a typed check beside an answer is not skipped" },
        .{ .json = "{\"id\":\"width\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::BIGINT AS n\"}}", .fail = true, .note = "INT32 against INT64 fails" },
        .{ .json = "{\"id\":\"width\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = false, .note = "the same INTEGER passes" },
        .{ .json = "{\"id\":\"wide\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "INT64 against INT32 fails" },
        .{ .json = "{\"id\":\"dbl\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1.5::DOUBLE AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1.5::DECIMAL(2,1) AS n\"}}", .fail = true, .note = "DOUBLE against DECIMAL fails" },
        .{ .json = "{\"id\":\"dbl\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1.5::DOUBLE AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1.5::DOUBLE AS n\"}}", .fail = false, .note = "DOUBLE against DOUBLE passes" },
        .{ .json = "{\"id\":\"dup\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id FROM '{path}' WHERE id = 2\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 2::INTEGER AS id\"}}", .fail = true, .note = "a missing duplicate fails" },
        .{ .json = "{\"id\":\"dup\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id FROM '{path}' WHERE id = 2\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT id FROM '{path}' WHERE id = 2 ORDER BY id DESC\"}}", .fail = false, .note = "the same rows in another order pass with no ORDER BY" },
        .{ .json = "{\"id\":\"swap\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"sql\":\"SELECT id AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k DESC\"}}", .fail = true, .note = "two rows swapped across different sort keys fail" },
        .{ .json = "{\"id\":\"tie-swap\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS v, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"sql\":\"SELECT id AS v, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k, id DESC\"}}", .fail = false, .note = "two tied rows swapped pass" },
        .{ .json = "{\"id\":\"cut\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k LIMIT 1\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"whole\":\"SELECT 9::INTEGER AS id, 1::BIGINT AS k\",\"sql\":\"SELECT 9::INTEGER AS id, 1::BIGINT AS k\"}}", .fail = true, .note = "a wrong row at the LIMIT cut fails" },
        .{ .json = "{\"id\":\"cut\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k LIMIT 1\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"whole\":\"SELECT id, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k\",\"sql\":\"SELECT id, 1::BIGINT AS k FROM '{path}' WHERE id IS NOT NULL ORDER BY k LIMIT 1\"}}", .fail = false, .note = "another valid row from a tie at the cut passes" },
        .{ .json = "{\"id\":\"ulp\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT v AS d FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1.4000000000000001::DOUBLE AS d\"}}", .typed = true, .fail = true, .note = "a DOUBLE off by an ulp fails with no bound" },
        .{ .json = "{\"id\":\"ulp\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT v AS d FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"bound\":{\"columns\":[\"d\"],\"max_ulps\":4},\"sql\":\"SELECT 1.4000000000000001::DOUBLE AS d\"}}", .typed = true, .fail = false, .note = "a named DOUBLE bound passes within its ulps" },
        .{ .json = "{\"id\":\"int-bound\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1000000000::BIGINT AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"bound\":{\"columns\":[\"n\"],\"max_ulps\":1000},\"sql\":\"SELECT 1000000001::BIGINT AS n\"}}", .fail = true, .note = "a bound does not let an integer differ" },
        .{ .json = "{\"id\":\"names\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS a FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS b\"}}", .fail = true, .note = "a wrong column name fails" },
        .{ .json = "{\"id\":\"names\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS a FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS a\"}}", .fail = false, .note = "the column name passes" },
        .{ .json = "{\"id\":\"zero-name\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS a FROM '{path}' WHERE false\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS b WHERE false\"}}", .fail = true, .note = "a wrong name at zero rows fails" },
        .{ .json = "{\"id\":\"zero-type\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS n FROM '{path}' WHERE false\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::BIGINT AS n WHERE false\"}}", .fail = true, .note = "a wrong type at zero rows fails" },
        .{ .json = "{\"id\":\"empty-order\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"order\":[],\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "an empty sort list fails" },
        .{ .json = "{\"id\":\"missing-order\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"missing\"}],\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "a sort column that is not in the output fails" },
        .{ .json = "{\"id\":\"float-bound\",\"fixture\":\"narrow\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT f FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"bound\":{\"columns\":[\"f\"],\"max_ulps\":4},\"sql\":\"SELECT f FROM '{path}'\"}}", .narrow = true, .fail = true, .note = "a bound on FLOAT fails" },
        .{ .json = "{\"id\":\"cast-limit\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT d FROM '{path}' LIMIT 1\",\"oracle\":{\"compare\":\"answer\",\"whole\":\"SELECT d FROM '{path}'\",\"sql\":\"SELECT 1.00::DECIMAL(5,2) AS d\"}}", .typed = true, .fail = true, .note = "a LIMIT does not cast 1.004 to 1.00" },
        .{ .json = "{\"id\":\"str-int\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT '1' AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "a string against an integer fails" },
        .{ .json = "{\"id\":\"bool-int\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT true AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "a boolean against an integer fails" },
        .{ .json = "{\"id\":\"int-text\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1 AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT '1'::VARCHAR AS n\"}}", .fail = true, .note = "an integer against text fails" },
        .{ .json = "{\"id\":\"extra\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id AS a, id AS b FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS a\"}}", .fail = true, .note = "an extra column fails" },
        .{ .json = "{\"id\":\"sublimit\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT ' LIMIT 100' AS s, id FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT ' LIMIT 100' AS s, id FROM '{path}' WHERE id = 1\"}}", .fail = false, .note = "a LIMIT inside the query is left as written" },
        .{ .json = "{\"id\":\"ts\",\"fixture\":\"typed\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT ts FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT ts FROM '{path}'\"}}", .typed = true, .fail = false, .note = "a timestamp matches the query's type" },
        .{ .json = "{\"id\":\"date\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT DATE '2024-01-01' AS d FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT DATE '2024-01-02' AS d\"}}", .fail = true, .note = "a different date fails" },
        .{ .json = "{\"id\":\"date\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT DATE '2024-01-01' AS d FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT DATE '2024-01-01' AS d\"}}", .fail = false, .note = "the same date passes" },
        .{ .json = "{\"id\":\"nan\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 'NaN'::DOUBLE AS d FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 'NaN'::DOUBLE AS d\"}}", .fail = false, .note = "NaN matches NaN" },
        .{ .json = "{\"id\":\"nan\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 'NaN'::DOUBLE AS d FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 'NaN'::VARCHAR AS d\"}}", .fail = true, .note = "NaN against the text NaN fails" },
        .{ .json = "{\"id\":\"one\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT 1.0::DOUBLE AS n FROM '{path}' WHERE id = 1\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::INTEGER AS n\"}}", .fail = true, .note = "1.0 against integer 1 fails" },
        .{ .json = "{\"id\":\"invert\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT CASE WHEN id = 1 THEN 1.4000000000000001::DOUBLE ELSE 1.4000000000000004::DOUBLE END AS k FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k DESC\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"bound\":{\"columns\":[\"k\"],\"max_ulps\":4},\"sql\":\"SELECT CASE WHEN id = 1 THEN 1.4000000000000001::DOUBLE ELSE 1.4000000000000004::DOUBLE END AS k FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k\"}}", .fail = true, .note = "a bound does not hide a reversed sort" },
        .{ .json = "{\"id\":\"tie-ulp\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT id, 1::BIGINT AS k, CASE WHEN id = 1 THEN 1.4::DOUBLE ELSE 2.4::DOUBLE END AS d FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k, id\",\"oracle\":{\"compare\":\"answer\",\"order\":[{\"column\":\"k\"}],\"bound\":{\"columns\":[\"d\"],\"max_ulps\":4},\"sql\":\"SELECT id, 1::BIGINT AS k, CASE WHEN id = 1 THEN 1.4000000000000001::DOUBLE ELSE 2.4::DOUBLE END AS d FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k, id DESC\"}}", .fail = false, .note = "a tied row may swap, and its DOUBLE stays within the bound" },
        .{ .json = "{\"id\":\"tiny\",\"fixture\":\"narrow\",\"emit\":\"rows_parquet\",\"sql\":\"SELECT n FROM '{path}'\",\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT 1::BIGINT AS n\"}}", .narrow = true, .fail = true, .note = "TINYINT against BIGINT fails" },
        .{ .json = "{\"id\":\"axes\",\"emit\":\"answer_parquet\",\"sql\":\"SELECT count(*) AS c FROM '{path}'\",\"axes\":[{\"jobs\":1},{\"jobs\":16},{\"max_memory\":\"64MB\"}],\"oracle\":{\"compare\":\"answer\",\"sql\":\"SELECT count(*) AS c FROM '{path}'\"}}", .fail = false, .note = "the answer is the same at -j1, -j16 and a tight memory limit" },
    };
    for (answer_cases) |ac| {
        const counts = if (ac.review)
            try selfCaseOver(run, arena, self_review_fixture, "", ac.json)
        else if (ac.narrow)
            try selfCaseOver(run, arena, self_narrow_fixture, "", ac.json)
        else if (ac.typed)
            try selfCaseOver(run, arena, self_typed_fixture, "", ac.json)
        else
            try selfCase(run, arena, "", ac.json);
        // A typed field is a second check, so a failure counts both.
        const want: usize = if (!ac.fail) 0 else if (std.mem.indexOf(u8, ac.json, "\"typed\":") != null) 2 else 1;
        expect(counts.failed == want, ac.note, &problems);
    }
    expect((try selfCase(run, arena, "",
        \\{"id": "seed", "cli": ["query", "--query", "SELECT 2::BIGINT AS id, 1::BIGINT AS k FROM '{path}' WHERE id = 1", "-o", "{out}"], "oracle": {"compare": "answer", "sql": "SELECT 2::BIGINT AS id, 1::BIGINT AS k"}},
        \\{"id": "stale", "cli": ["query", "--query", "SELECT 999::BIGINT AS id, 999::BIGINT AS k FROM '{path}' WHERE id = 1", "-o", "{out.parquet}"], "oracle": {"compare": "answer", "sql": "SELECT 2::BIGINT AS id, 1::BIGINT AS k"}}
    )).failed == 1, "a CLI case does not read the previous case's file", &problems);
    expect((try selfCase(run, arena, "",
        \\{"id": "old-ranks", "emit": "rows", "sql": "SELECT id AS n FROM '{path}' WHERE id = 1", "oracle": {"compare": "tied_rows", "ranks": [], "sql": "SELECT 1::INTEGER AS n"}}
    )).failed == 1, "an empty ranks list fails", &problems);
    expect((try selfCaseOver(run, arena, self_typed_fixture, "",
        \\{"id": "old-cast", "fixture": "typed", "emit": "rows", "sql": "SELECT d FROM '{path}' LIMIT 1", "oracle": {"compare": "tied_rows", "sql": "SELECT 1.00::DECIMAL(5,2) AS d LIMIT 1"}}
    )).failed == 1, "a LIMIT cast no longer rounds 1.004 to 1.00", &problems);
    expect((try selfCase(run, arena, "",
        \\{"id": "old-invert", "emit": "rows", "sql": "SELECT CASE WHEN id = 1 THEN 1.4000000000000001::DOUBLE ELSE 1.4000000000000004::DOUBLE END AS k FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k DESC", "oracle": {"compare": "tied_rows", "ranks": [0], "double_sums": {"key": "k", "columns": ["k"], "max_ulps": 4}, "sql": "SELECT CASE WHEN id = 1 THEN 1.4000000000000001::DOUBLE ELSE 1.4000000000000004::DOUBLE END AS k FROM '{path}' WHERE id = 1 OR id = 2 ORDER BY k"}}
    )).failed == 1, "a bound does not hide a reversed rank", &problems);
    expect((try selfCaseOver(run, arena, self_narrow_fixture, "",
        \\{"id": "old-float", "fixture": "narrow", "emit": "rows", "sql": "SELECT f FROM '{path}'", "oracle": {"compare": "tied_rows", "double_sums": {"key": "f", "columns": ["f"], "max_ulps": 4}, "sql": "SELECT f FROM '{path}'"}}
    )).failed == 1, "a bound on FLOAT fails", &problems);
    problems += parity.selfTest();
    if (problems != 0) {
        std.debug.print("check: self-test found {d} guards that let a wrong result through\n", .{problems});
        std.process.exit(1);
    }
    std.debug.print("check: self-test passed ({d} cases ran, {d} expected failures)\n", .{ run.counts.total, run.counts.failed });
}

test "the default work directory is the same from every worktree and scratch directory" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Nothing about the worktree or ZPQ_TEST_PARQUET_DIR is an input.
    try std.testing.expectEqualStrings("/home/u/.cache/zpq-check/work", try defaultWork(a, null, null, "/home/u"));
    try std.testing.expectEqualStrings("/home/u/.cache/zpq-check/work", try defaultWork(a, "", "", "/home/u"));
    try std.testing.expectEqualStrings("/x/zpq-check/work", try defaultWork(a, null, "/x", "/home/u"));
    try std.testing.expectEqualStrings("/t/w", try defaultWork(a, "/t/w", "/x", "/home/u"));
}

test "two runs on one work directory take turns, and killing the runner alone does not release the lock" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    const zt = @import("zpq").test_scratch;
    var tmp = zt.tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const io = std.testing.io;
    const path = try std.fs.path.join(a, &.{ tmp.path, ".lock" });
    const held = try holdWorkDir(a, io, tmp.path);
    // A second holder is refused without blocking: the first holds the lock.
    try std.testing.expectError(error.WouldBlock, std.Io.Dir.cwd().createFile(io, path, .{
        .truncate = false,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }));
    // A fixture writer the runner started, then the runner dies (its descriptor closes, as the kernel does on a kill).
    var writer = try std.process.spawn(io, .{
        .argv = &.{ "sleep", "30" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
    });
    held.close(io);
    try std.testing.expectError(error.WouldBlock, std.Io.Dir.cwd().createFile(io, path, .{
        .truncate = false,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }));
    // The last writer exits: the next run may go.
    std.posix.kill(writer.id.?, .KILL) catch {};
    _ = try writer.wait(io);
    const next = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true });
    next.close(io);
}

test {
    _ = compare;
    _ = oracle_mod;
    _ = verdict;
    _ = verdicts;
    _ = receipt;
    _ = @import("import_order.zig");
}

test "a list variable splices into a template list and nests elsewhere" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const arena = state.allocator();
    var env: std.StringArrayHashMapUnmanaged(std.json.Value) = .empty;
    const flags = try std.json.parseFromSliceLeaky(std.json.Value, arena, "[\"-j\", \"3\"]", .{});
    try env.put(arena, "flags", flags);
    try env.put(arena, "none", try std.json.parseFromSliceLeaky(std.json.Value, arena, "[]", .{}));
    const t = try std.json.parseFromSliceLeaky(std.json.Value, arena,
        \\{"cli": ["query", "${flags}", "${none}"], "names": "${flags}", "gone": "${unset}"}
    , .{});
    const v = (try instantiate(arena, t, &env)).object;
    const cli = v.get("cli").?.array.items;
    try std.testing.expectEqual(@as(usize, 3), cli.len);
    try std.testing.expectEqualStrings("3", cli[2].string);
    try std.testing.expectEqual(@as(usize, 2), v.get("names").?.array.items.len);
    try std.testing.expect(v.get("gone") == null);
}
