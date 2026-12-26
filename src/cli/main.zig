//! The `zpq` program: reads the command line, runs one command and turns its outcome into output and an exit code.
//! What each command takes is in `help/`, one text per command. The manual page and the shell completions are generated
//! from the same texts.

const std = @import("std");
const zpq = @import("zpq");
const writeByteCopy = @import("summary.zig").writeByteCopy;
const nowMonoNs = zpq.clock.monoNs;
const build_options = @import("build_options");

const metadata = zpq.core.parquet.metadata;
const schema = zpq.core.schema;
const column = zpq.core.parquet.column;
const schema_tree = zpq.core.parquet.schema_tree;
const engine = zpq.engine;
const s3 = zpq.io.s3;
const local_fs = zpq.local_fs;
const Diag = zpq.core.diag.Diag;

const help = @import("help.zig");
const setops = engine.setops;
const stages = engine.stages;

var machine_diagnostics = false;
var diagnostic_buffer: [16 * 1024]u8 = undefined;
var diagnostic_len: usize = 0;

pub const std_options: std.Options = .{ .logFn = cliLog, .signal_stack_size = zpq.core.spawn.signal_stack_size };
fn cliLog(comptime level: std.log.Level, comptime scope: @EnumLiteral(), comptime fmt: []const u8, args: anytype) void {
    if (!machine_diagnostics) zpq.core.remote_url.logFn(level, scope, fmt, args);
}

fn wantsJsonSummary(args: std.process.Args, gpa: std.mem.Allocator) if (@import("builtin").os.tag == .windows) anyerror!bool else bool {
    var it = if (@import("builtin").os.tag == .windows) try std.process.Args.Iterator.initAllocator(args, gpa) else std.process.Args.Iterator.init(args);
    defer if (@import("builtin").os.tag == .windows) it.deinit();
    _ = it.next();
    const command = it.next() orelse return false;
    if (!std.mem.eql(u8, command, "query")) return false;
    while (it.next()) |a| {
        if (std.mem.eql(u8, a, "--summary=json")) return true;
        // Values are opaque, even when their text happens to spell a flag.
        const values = [_][]const u8{
            "--output",    "-o",               "--filter",          "-f",                "--columns",      "-c",                  "--select",     "-s",
            "--aggregate", "-a",               "--query",           "-q",                "--codec",        "--compress-priority", "--threads",    "-j",
            "-g",          "--bloom-filter",   "--format",          "--limit",           "--group-by",     "--column-order",      "--max-memory", "--max-expression-depth",
            "--profile",   "--row-group-size", "--row-group-bytes", "--parquet-version", "--input-format", "--csv-delimiter",     "--csv-null",   "--csv-types",
        };
        for (values) |flag| if (std.mem.eql(u8, a, flag)) {
            _ = it.next();
            break;
        };
    }
    return false;
}

fn captureSqlDiagnostic(message_in: []const u8) void {
    // The JSON error is no command's output: as the libzpq and Lambda responses, it names none.
    const message = zpq.frontend.withoutCommand(message_in);
    const n = @min(message.len, diagnostic_buffer.len - diagnostic_len);
    @memcpy(diagnostic_buffer[diagnostic_len..][0..n], message[0..n]);
    diagnostic_len += n;
}

pub fn diagnosticPrint(comptime fmt: []const u8, args: anytype) void {
    zpq.core.remote_url.redactPrintTo(if (machine_diagnostics) captureSqlDiagnostic else null, fmt, args);
}

fn emitErrorTo(w: anytype, err: anyerror) !void {
    try w.writeAll("{\"type\":\"error\",\"ok\":false,\"code\":\"");
    try engine.writeJsonString(w, @errorName(err));
    try w.writeAll("\",\"message\":\"");
    const said = std.mem.trimEnd(u8, diagnostic_buffer[0..diagnostic_len], "\n");
    try engine.writeRedactedJsonString(w, if (said.len > 0) said else @errorName(err));
    try w.writeAll("\"}\n");
}

fn emitError(err: anyerror) !void {
    var w: StdoutWriter = .{ .fd = std.Io.File.stderr().handle };
    try emitErrorTo(&w, err);
    try w.flush();
}

pub fn main(init: std.process.Init) void {
    zpq.core.expr.program_check.begin();
    runMain(init) catch |err| {
        if (err == error.BrokenPipe) exitWith(141);
        zpq.core.remote_url.stderrPrint("zpq: {s}\n", .{zpq.frontend.failureMessage(err)});
        exitWith(1);
    };
    zpq.core.expr.program_check.flush();
}

/// Leave with `code` after writing what this process did to the expression program's parity log (a no-op unless that
/// check is engaged): a refusal is the path on which the log's account of a query is most easily lost.
fn exitWith(code: u8) noreturn {
    zpq.core.expr.program_check.flush();
    std.process.exit(code);
}

fn runMain(init: std.process.Init) !void {
    zpq.cpu_level.require();
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    if (@import("builtin").os.tag == .windows) try zpq.core.system.initWindowsEnv(init.minimal.environ, gpa);
    defer if (@import("builtin").os.tag == .windows) zpq.core.system.deinitWindowsEnv();
    local_fs.raiseOpenFileLimit();
    zpq.core.memory.fixHeapThreshold();
    machine_diagnostics = if (@import("builtin").os.tag == .windows) try wantsJsonSummary(init.minimal.args, gpa) else wantsJsonSummary(init.minimal.args, gpa);
    // Human diagnostics print unbounded; machine ones are captured into the JSON error.
    if (machine_diagnostics) zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
    defer zpq.frontend.diagnostic_fn = null;
    // And the SQL parser's, before any query is read (a window query is planned before the others).
    if (machine_diagnostics) zpq.core.expr.parse_admit.diagnostic_fn = captureSqlDiagnostic;
    defer zpq.core.expr.parse_admit.diagnostic_fn = null;
    if (comptime build_options.enable_sql) {
        if (machine_diagnostics) zpq.core.expr.sql_parser.diagnostic_fn = captureSqlDiagnostic;
    }
    defer if (comptime build_options.enable_sql) {
        zpq.core.expr.sql_parser.diagnostic_fn = null;
    };
    var iter = if (@import("builtin").os.tag == .windows) try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa) else std.process.Args.Iterator.init(init.minimal.args);
    defer if (@import("builtin").os.tag == .windows) iter.deinit();
    _ = iter.next(); // skip program name
    // Fan-out shares its coordinator with the Lambda entry point.
    const cmd = iter.next() orelse {
        try printHelp(.zpq);
        return;
    };
    if (std.mem.eql(u8, cmd, "fanout")) {
        const result = @import("fanout.zig").run(init, &iter, gpa) catch |err| {
            if (err == error.BadArgs) exitWith(2);
            if (err == error.FanoutFailed) exitWith(1); // It has said why.
            return err;
        };
        defer gpa.free(result);
        var out: StdoutWriter = .{};
        try out.writeAll(result);
        try out.writeAll("\n");
        try out.flush();
        return;
    }
    if (help.asked(cmd) or std.mem.eql(u8, cmd, "help")) {
        try printHelp(if (iter.next()) |name| std.meta.stringToEnum(help.Page, name) orelse .zpq else .zpq);
        return;
    }
    if (std.mem.eql(u8, cmd, "--version") or std.mem.eql(u8, cmd, "-V") or std.mem.eql(u8, cmd, "version")) {
        var ws: StdoutWriter = .{};
        defer ws.flush() catch {};
        const info = @import("cli_version");
        try ws.print("zpq {s} ({s})\n", .{ build_options.version, info.revision });
        if (iter.next()) |arg| if (std.mem.eql(u8, arg, "--build-info")) {
            try ws.print("optimize={s} cpu={s} strip={}\n", .{ @tagName(@import("builtin").mode), info.cpu, info.strip });
        };
        try ws.flush();
        return;
    }
    if (std.mem.eql(u8, cmd, "query")) {
        var diag: Diag = .{};
        // Failed-input diagnostics borrow expanded SQL paths through error emission below.
        var query_arena = std.heap.ArenaAllocator.init(gpa);
        defer query_arena.deinit();
        runQuery(init, &iter, &diag, query_arena.allocator()) catch |err| {
            if (err == error.BrokenPipe) exitWith(141);
            zpq.frontend.queryError(err, &diag);
            if (machine_diagnostics) try emitError(err);
            exitWith(queryExitCode(err, diag.execution_started));
        };
        local_fs.releaseLeft();
        return;
    }
    if (std.mem.eql(u8, cmd, "conform")) {
        const path = iter.next() orelse {
            diagnosticPrint("zpq conform: give one local Parquet path; see `zpq conform --help`\n", .{});
            exitWith(2);
        };
        if (help.asked(path)) return printHelp(.conform);
        if (iter.next() != null or std.mem.startsWith(u8, path, "-")) {
            diagnosticPrint("zpq conform: use one local path; see `zpq conform --help`\n", .{});
            exitWith(2);
        }
        if (!try runConform(gpa, path)) exitWith(1);
        return;
    }
    if (std.mem.eql(u8, cmd, "inspect")) {
        runInspect(init, &iter) catch |err| {
            if (err == error.BrokenPipe) exitWith(141);
            if (err != error.InspectionFailed and err != error.BadArgs) {
                diagnosticPrint("zpq inspect: {s}\n", .{if (err == error.NoInputs)
                    "give one or more Parquet paths; see `zpq inspect --help`"
                else
                    zpq.frontend.failureMessage(err)});
            }
            exitWith(if (err == error.BadArgs or err == error.NoInputs) @as(u8, 2) else @as(u8, 1));
        };
        return;
    }
    if (std.mem.eql(u8, cmd, "schema")) {
        const path = iter.next() orelse {
            diagnosticPrint("zpq schema: give one Parquet path or remote URL (s3://, az://, abfs://, https://)\n", .{});
            exitWith(2);
        };
        if (help.asked(path)) return printHelp(.schema);
        if (iter.next() != null or std.mem.startsWith(u8, path, "-")) {
            diagnosticPrint("zpq schema: use one path; use inspect for multiple files\n", .{});
            exitWith(2);
        }
        try runSchema(init, path);
        return;
    }
    if (isSql(cmd))
        diagnosticPrint("zpq: SQL goes after `zpq query --query`\n", .{})
    else
        diagnosticPrint("unknown subcommand: {s}; use `zpq --help` for commands\n", .{cmd});
    exitWith(2);
}

/// A query where a command or a file's name belongs.
fn isSql(text: []const u8) bool {
    return std.ascii.findIgnoreCase(text, " from ") != null and
        (std.ascii.startsWithIgnoreCase(text, "select ") or std.ascii.startsWithIgnoreCase(text, "with "));
}

/// A file may be called "with data from 2024.parquet".
fn exists(io: std.Io, path: []const u8) bool {
    std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    return true;
}

fn printHelp(page: help.Page) !void {
    var ws: StdoutWriter = .{};
    try ws.writeAll(help.text(page));
    try ws.flush();
}

const CliFormat = enum { csv, jsonl, json, parquet, arrow };

const QueryOptions = struct {
    stage_timestamps: bool = false,
    inputs_raw: std.ArrayList([]const u8) = .empty,
    output: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    columns_csv: ?[]const u8 = null,
    select: ?[]const u8 = null,
    aggregate: ?[]const u8 = null,
    explain: bool = false,
    /// Not in the help: the new engine, whichever one is the default.
    spine: bool = false,
    /// Not in the help either: start every worker, however little there is to do, so that tests with small files see
    /// what several do.
    all_workers: bool = false,
    query: ?[]const u8 = null,
    fsync: bool = zpq.output_publication.default_fsync,
    codec: ?schema.CompressionCodec = null,
    parquet_version: schema.ParquetVersion = .v2,
    compress_priority: engine.CompressPriority = .size,
    parallelism: usize = 0,
    scan_all: bool = false,
    trust_stats: bool = false,
    cache: bool = false,
    fast_levels: bool = false,
    unordered: bool = false,
    format: ?CliFormat = null,
    summary: bool = false,
    limit: ?usize = null,
    max_memory: ?usize = null,
    /// How deep the query's expressions may nest, as DuckDB counts them (`core/limits`); stage queries inherit it.
    max_expression_depth: u32 = zpq.core.limits.default.max_expression_depth,
    /// The query's text is zpq's own, written from queries already admitted (a set operation's combining query): it is
    /// not held to the depth limit again.
    internal_text: bool = false,
    row_group: engine.RowGroupTarget = .{},
    group_by: ?[]const u8 = null,
    select_cols: ?[]const zpq.core.expr.ast.SelectColumn = null,
    result_order: zpq.core.expr.ast.ResultOrder = .{},
    column_order: ?[]const u8 = null,
    profile_out: ProfileOut = .{},
    bloom_filters_enabled: bool = true,
    bloom_filters: std.ArrayList(engine.BloomSpec) = .empty,
    input_format: engine.types.InputFormat = .auto,
    csv: engine.csv_write.Options = .{},
    csv_nulls: std.ArrayList([]const u8) = .empty,
    csv_types: std.ArrayList(engine.csv_write.Options.Pinned) = .empty,
    /// False for a query after which the process goes on (a set operation's branches): its tables and mappings are
    /// released, not left for the process to drop at exit.
    exit_after: bool = true,
    pool_registry: ?*engine.PoolRegistry = null,
    /// A set operation's final query: the branches' own input files, which its output may not name (its inputs are
    /// scratch files, so the ordinary check alone would not see them).
    protect: []const []const u8 = &.{},
    /// A set operation's branch: refuses an input that is this output, before it reads anything.
    refuse_output: ?[]const u8 = null,
    /// Internal stage-rewrite flags set by `stages.zig` across lowered multi-stage dispatches.
    preserve_required_i64: bool = false,
    in_stage_rewrite: bool = false,
    /// A plan a stage rule built from the parse tree: it runs as parsed, with no stage dispatch and no parse.
    prebuilt: ?*const zpq.core.expr.sql_parser.ParsedQuery = null,
    /// A set operation's branch: receives the input files the query expanded to.
    collect_inputs: ?*std.ArrayList([]const u8) = null,
    /// Query-owned in-memory stage store shared across staged subqueries/CTEs/windows.
    mem_store: ?*engine.mem_stage.Store = null,
    /// When set, this staged invocation attempts to capture its output into `mem_store` under this key.
    mem_capture_key: ?[]const u8 = null,

    fn deinit(self: *QueryOptions, gpa: std.mem.Allocator) void {
        self.bloom_filters.deinit(gpa);
        self.inputs_raw.deinit(gpa);
        self.csv_nulls.deinit(gpa);
        self.csv_types.deinit(gpa);
    }

    fn outputFormat(self: *const QueryOptions) CliFormat {
        if (self.format) |format| return format;
        const path = self.output orelse return .jsonl;
        return if (std.mem.eql(u8, path, "-")) .jsonl else .parquet;
    }

    /// Refuses what can't be asked for together, whichever engine it is for.
    fn checkTogether(self: *const QueryOptions) !void {
        const rows = self.select != null or self.columns_csv != null;
        if (self.query != null) {
            if (self.inputs_raw.items.len > 0) {
                diagnosticPrint("zpq query: cannot specify input files on the command line when using --query\n", .{});
                return error.BadArgs;
            }
            if (rows or self.aggregate != null or self.filter != null or self.group_by != null or self.column_order != null) {
                diagnosticPrint("zpq query: --query is mutually exclusive with --select / --aggregate / --filter / --columns / --group-by / --column-order\n", .{});
                return error.BadArgs;
            }
        } else {
            if (self.inputs_raw.items.len == 0) {
                diagnosticPrint("zpq query: missing <input.parquet> [more.parquet ...]\n", .{});
                return error.BadArgs;
            }
            if (self.select != null and self.columns_csv != null) {
                diagnosticPrint("zpq query: --select is mutually exclusive with --columns\n", .{});
                return error.AggregateMutexWithSelect;
            }
            if (self.aggregate != null and rows) {
                diagnosticPrint("zpq query: --aggregate is mutually exclusive with --select / --columns\n", .{});
                return error.BadArgs;
            }
            if (self.group_by != null and rows) {
                diagnosticPrint("zpq query: --group-by is mutually exclusive with --select / --columns\n", .{});
                return error.BadArgs;
            }
            if (self.column_order != null and self.group_by == null) {
                diagnosticPrint("zpq query: --column-order requires --group-by\n", .{});
                return error.BadArgs;
            }
        }
        const output = self.output orelse {
            if (self.bloom_filters.items.len == 0) return;
            diagnosticPrint("zpq query: --bloom-filter requires --output\n", .{});
            return error.BadArgs;
        };
        if (!self.explain and self.outputFormat() != .parquet and zpq.core.remote_url.isRemoteUrl(output)) {
            diagnosticPrint("zpq query: only Parquet can be written to a remote destination\n", .{});
            return error.BadArgs;
        }
    }

    /// The query itself, in SQL or in flags.
    fn statement(self: *const QueryOptions, env: std.process.Environ) zpq.route.Statement {
        var admit = admission(self, env);
        admit.report = if (comptime build_options.enable_sql) zpq.core.expr.sql_parser.diagnostic_fn else zpq.core.expr.parse_admit.diagnostic_fn;
        const csv: ?bool = switch (self.input_format) {
            .auto => null,
            .csv => true,
            .parquet => false,
        };
        return .{ .admit = admit, .csv = csv, .query = if (self.query) |sql| .{ .sql = sql } else .{ .flags = .{
            .inputs = self.inputs_raw.items,
            .columns = self.columns_csv,
            .select = self.select,
            .filter = self.filter,
            .group_by = self.group_by,
            .aggregate = self.aggregate,
            .column_order = self.column_order,
        } } };
    }

    /// All that `gaps` can find.
    const possible_gaps: zpq.route.Gaps = .initMany(&.{ .stage_timestamps, .parquet_output });

    /// What is asked for beside the query that not every engine can do.
    fn gaps(self: *const QueryOptions) zpq.route.Gaps {
        return .init(.{
            .stage_timestamps = self.stage_timestamps,
            .parquet_output = self.outputFormat() == .parquet,
        });
    }

    fn parse(self: *QueryOptions, gpa: std.mem.Allocator, io: std.Io, iter: *std.process.Args.Iterator) !bool {
        while (iter.next()) |tok| {
            if (help.asked(tok)) {
                try printHelp(.query);
                return false;
            } else if (std.mem.eql(u8, tok, "--output") or std.mem.eql(u8, tok, "-o")) {
                self.output = iter.next() orelse {
                    diagnosticPrint("zpq query: --output requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--filter") or std.mem.eql(u8, tok, "-f")) {
                self.filter = iter.next() orelse {
                    diagnosticPrint("zpq query: --filter requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--columns") or std.mem.eql(u8, tok, "-c")) {
                self.columns_csv = iter.next() orelse {
                    diagnosticPrint("zpq query: --columns requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--select") or std.mem.eql(u8, tok, "-s")) {
                self.select = iter.next() orelse {
                    diagnosticPrint("zpq query: --select requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--explain")) {
                self.explain = true;
            } else if (std.mem.eql(u8, tok, "--spine")) {
                self.spine = true;
            } else if (std.mem.eql(u8, tok, "--all-workers")) {
                self.all_workers = true;
            } else if (std.mem.eql(u8, tok, "--aggregate") or std.mem.eql(u8, tok, "-a")) {
                self.aggregate = iter.next() orelse {
                    diagnosticPrint("zpq query: --aggregate requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--query") or std.mem.eql(u8, tok, "-q")) {
                self.query = iter.next() orelse {
                    diagnosticPrint("zpq query: --query requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--fsync")) {
                self.fsync = true;
            } else if (std.mem.eql(u8, tok, "--no-fsync")) {
                self.fsync = false;
            } else if (std.mem.eql(u8, tok, "--codec")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --codec requires a value\n", .{});
                    return error.BadArgs;
                };
                if (std.ascii.eqlIgnoreCase(v, "zstd")) {
                    self.codec = .ZSTD;
                } else if (std.ascii.eqlIgnoreCase(v, "uncompressed")) {
                    self.codec = .UNCOMPRESSED;
                } else if (std.ascii.eqlIgnoreCase(v, "gzip")) {
                    self.codec = .GZIP;
                } else if (std.ascii.eqlIgnoreCase(v, "lz4") or std.ascii.eqlIgnoreCase(v, "lz4_raw")) {
                    self.codec = .LZ4_RAW;
                } else if (std.ascii.eqlIgnoreCase(v, "snappy")) {
                    self.codec = .SNAPPY;
                } else {
                    diagnosticPrint("zpq query: invalid codec: {s}\n", .{v});
                    return error.BadArgs;
                }
            } else if (std.mem.eql(u8, tok, "--parquet-version")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --parquet-version requires a value\n", .{});
                    return error.BadArgs;
                };
                self.parquet_version = std.meta.stringToEnum(schema.ParquetVersion, v) orelse {
                    diagnosticPrint("zpq query: invalid parquet version: {s} (v1 or v2)\n", .{v});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--compress-priority")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --compress-priority requires a value\n", .{});
                    return error.BadArgs;
                };
                self.compress_priority = std.meta.stringToEnum(engine.CompressPriority, v) orelse {
                    diagnosticPrint("zpq query: invalid compress priority: {s} (size or speed)\n", .{v});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--threads") or std.mem.eql(u8, tok, "-j")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --threads requires a value\n", .{});
                    return error.BadArgs;
                };
                self.parallelism = std.fmt.parseInt(usize, v, 10) catch {
                    diagnosticPrint("zpq query: invalid threads value: {s}\n", .{v});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--input-format")) {
                const v = iter.next() orelse "";
                self.input_format = std.meta.stringToEnum(engine.types.InputFormat, v) orelse {
                    diagnosticPrint("zpq query: --input-format takes parquet or csv\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--csv-delimiter")) {
                const v = iter.next() orelse "";
                const tab = std.mem.eql(u8, v, "\\t") or std.ascii.eqlIgnoreCase(v, "tab");
                const one = v.len == 1 and v[0] != '"' and v[0] != '\n' and v[0] != '\r';
                self.csv.delimiter = if (tab) '\t' else if (one) v[0] else {
                    diagnosticPrint("zpq query: --csv-delimiter takes one character (or \\t / tab),\n" ++
                        "  not a quote or a newline\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--csv-header")) {
                self.csv.header = true;
            } else if (std.mem.eql(u8, tok, "--csv-no-header")) {
                self.csv.header = false;
            } else if (std.mem.eql(u8, tok, "--csv-strict")) {
                self.csv.strict = true;
            } else if (std.mem.eql(u8, tok, "--csv-null")) {
                try self.csv_nulls.append(gpa, iter.next() orelse {
                    diagnosticPrint("zpq query: --csv-null requires a value\n", .{});
                    return error.BadArgs;
                });
            } else if (std.mem.eql(u8, tok, "--csv-types")) {
                const v = iter.next() orelse "";
                parseCsvTypes(gpa, v, &self.csv_types) catch {
                    diagnosticPrint("zpq query: --csv-types takes COL:TYPE[,COL:TYPE...] with TYPE one of\n" ++
                        "  BIGINT, DOUBLE, DECIMAL(p,s), DATE, TIMESTAMP, TIMESTAMP_NS, TIMESTAMPTZ,\n" ++
                        "  BOOLEAN, VARCHAR, BLOB\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--no-bloom-filters")) {
                self.bloom_filters_enabled = false;
            } else if (std.mem.eql(u8, tok, "--bloom-filter")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --bloom-filter requires a value\n", .{});
                    return error.BadArgs;
                };
                try self.bloom_filters.append(gpa, engine.BloomSpec.parse(v) catch {
                    diagnosticPrint("zpq query: invalid --bloom-filter: {s} (want COL or COL:FPP, 0 < FPP < 1)\n", .{v});
                    return error.BadArgs;
                });
            } else if (std.mem.eql(u8, tok, "--scan-all")) {
                self.scan_all = true; // valueless: disable all stats shortcuts, decode everything
            } else if (std.mem.eql(u8, tok, "--cache")) {
                self.cache = true;
            } else if (std.mem.eql(u8, tok, "--trust-stats")) {
                self.trust_stats = true; // valueless: opt in to stats-as-answer for min/max/sum
            } else if (std.mem.eql(u8, tok, "--fast-levels")) {
                self.fast_levels = true; // valueless: skip def levels on provably no-null pages
            } else if (std.mem.eql(u8, tok, "--unordered")) {
                self.unordered = true; // valueless: GROUP BY order and float bits may vary
            } else if (std.mem.eql(u8, tok, "--format")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --format requires a value\n", .{});
                    return error.BadArgs;
                };
                if (std.ascii.eqlIgnoreCase(v, "arrow")) {
                    self.format = .arrow;
                } else if (std.ascii.eqlIgnoreCase(v, "csv")) {
                    self.format = .csv;
                } else if (std.ascii.eqlIgnoreCase(v, "jsonl") or std.ascii.eqlIgnoreCase(v, "ndjson")) {
                    self.format = .jsonl;
                } else if (std.ascii.eqlIgnoreCase(v, "json")) {
                    self.format = .json;
                } else if (std.ascii.eqlIgnoreCase(v, "parquet")) {
                    self.format = .parquet;
                } else {
                    diagnosticPrint("zpq query: invalid format: {s}\n", .{v});
                    return error.BadArgs;
                }
            } else if (std.mem.eql(u8, tok, "--summary=json")) {
                self.summary = true;
            } else if (std.mem.eql(u8, tok, "--limit")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --limit requires a value\n", .{});
                    return error.BadArgs;
                };
                if (self.limit != null) {
                    diagnosticPrint("zpq query: duplicate --limit\n", .{});
                    return error.BadArgs;
                }
                self.limit = std.fmt.parseInt(usize, v, 10) catch {
                    diagnosticPrint("zpq query: invalid limit value: {s}\n", .{v});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--group-by") or std.mem.eql(u8, tok, "-g")) {
                self.group_by = iter.next() orelse {
                    diagnosticPrint("zpq query: --group-by requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--column-order")) {
                self.column_order = iter.next() orelse {
                    diagnosticPrint("zpq query: --column-order requires a value\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--max-memory")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --max-memory requires a value\n", .{});
                    return error.BadArgs;
                };
                self.max_memory = zpq.core.system.parseSizeString(v) catch {
                    diagnosticPrint("zpq query: invalid max-memory value: {s} (examples: 500MB, 1.5GB, 1024)\n", .{v});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--max-expression-depth")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --max-expression-depth requires a value\n", .{});
                    return error.BadArgs;
                };
                self.max_expression_depth = zpq.core.limits.parseDepth(v) orelse {
                    diagnosticPrint(
                        "zpq query: invalid --max-expression-depth: {s} (a whole number of levels, 1 or more; " ++
                            "DuckDB's default is 1000)\n",
                        .{v},
                    );
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--row-group-size")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --row-group-size requires a value\n", .{});
                    return error.BadArgs;
                };
                self.row_group.rows = std.fmt.parseInt(usize, v, 10) catch 0;
                if (self.row_group.rows == 0) {
                    diagnosticPrint("zpq query: invalid --row-group-size: {s} (a positive number of rows)\n", .{v});
                    return error.BadArgs;
                }
            } else if (std.mem.eql(u8, tok, "--row-group-bytes")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --row-group-bytes requires a value\n", .{});
                    return error.BadArgs;
                };
                self.row_group.bytes = zpq.core.system.parseSizeString(v) catch 0;
                if (self.row_group.bytes == 0) {
                    diagnosticPrint("zpq query: invalid --row-group-bytes: {s} (examples: 64MB, 1GB)\n", .{v});
                    return error.BadArgs;
                }
            } else if (std.mem.eql(u8, tok, "--profile")) {
                self.profile_out.trace_path = iter.next() orelse {
                    diagnosticPrint("zpq query: --profile requires a path\n", .{});
                    return error.BadArgs;
                };
            } else if (std.mem.eql(u8, tok, "--profile-summary") or std.mem.startsWith(u8, tok, "--profile-summary=")) {
                const v = if (tok.len > "--profile-summary".len) tok["--profile-summary=".len..] else "text";
                self.profile_out.summary = std.meta.stringToEnum(ProfileOut.Format, v) orelse {
                    diagnosticPrint("zpq query: invalid --profile-summary format: {s} (supported: text, json)\n", .{v});
                    return error.BadArgs;
                };
            } else if ((isSql(tok) and !exists(io, tok)) or std.mem.eql(u8, tok, "--sql") or std.mem.startsWith(u8, tok, "--sql=")) {
                diagnosticPrint("zpq query: SQL goes after --query, or -q\n", .{});
                return error.BadArgs;
            } else if (std.mem.startsWith(u8, tok, "-")) {
                diagnosticPrint("zpq query: unrecognized option: {s}; see `zpq query --help`\n", .{tok});
                return error.BadArgs;
            } else {
                try self.inputs_raw.append(gpa, tok);
            }
        }

        return true;
    }
};

/// Runs a set operation's queries through `runParsed`, each on a copy of the user's options.
const SetopStager = struct {
    init: std.process.Init,
    options: *const QueryOptions,
    diag: *Diag,
    arena: std.mem.Allocator,
    /// The input files of every branch run so far.
    collected: std.ArrayList([]const u8) = .empty,
    /// A CTE's scratch directory. A query that names it reads Parquet scratch files, whatever `--input-format` says;
    /// one that does not reads the user's inputs, with their input options. Null for a set operation, whose last query
    /// reads only scratch.
    cte_dir: ?[]const u8 = null,
    mem_store: ?*engine.mem_stage.Store = null,
    threads: usize = 1,

    fn readsScratch(self: *const SetopStager, sql: []const u8) bool {
        const dir = self.cte_dir orelse return true;
        return std.mem.indexOf(u8, sql, dir) != null;
    }

    fn interface(self: *SetopStager) setops.Stager {
        return .{
            .ptr = self,
            .stage = stage,
            .finish = finish,
            .say = say,
            .mem_store = self.mem_store,
            .threads = self.threads,
        };
    }

    fn stage(ptr: *anyopaque, sql: []const u8, out: []const u8, leaf: bool) anyerror!void {
        const self: *SetopStager = @ptrCast(@alignCast(ptr));
        unstarted(self.diag);
        var o = stageOptions(self.options.*, sql, out, leaf);
        if (leaf) o.collect_inputs = &self.collected;
        if (self.cte_dir != null and leaf) o.preserve_required_i64 = self.options.preserve_required_i64;
        if (leaf and self.cte_dir != null and self.readsScratch(sql)) parquetInputs(&o);
        o.mem_store = self.mem_store;
        if (self.mem_store != null) {
            o.mem_capture_key = out;
            runParsed(self.init, &o, self.diag, self.arena) catch |err| {
                if (err != error.MemCaptureDeclined) return err;
                // In-memory capture declined (unsupported schema or tight budget): unwind and replay to disk cleanly.
                if (std.fs.path.dirname(out)) |dir| {
                    if (dir.len > 0) try setops.ensureScratchDir(self.init.io, dir);
                }
                o.mem_capture_key = null;
                self.diag.* = .{};
                try runParsed(self.init, &o, self.diag, self.arena);
            };
            return;
        }
        if (std.fs.path.dirname(out)) |dir| {
            if (dir.len > 0) try setops.ensureScratchDir(self.init.io, dir);
        }
        try runParsed(self.init, &o, self.diag, self.arena);
    }

    fn finish(ptr: *anyopaque, sql: []const u8, origin: setops.Origin) anyerror!void {
        const self: *SetopStager = @ptrCast(@alignCast(ptr));
        unstarted(self.diag);
        var o = self.options.*;
        o.query = sql;
        o.internal_text = origin == .generated;
        if (self.readsScratch(sql)) parquetInputs(&o);
        o.protect = self.collected.items;
        o.mem_store = self.mem_store;
        o.mem_capture_key = if (self.mem_store != null) self.options.mem_capture_key else null;
        if (o.mem_capture_key == null) if (o.output) |out_path| if (std.fs.path.dirname(out_path)) |dir| {
            if (dir.len > 0) {
                if (setops.isScratchName(dir)) {
                    try setops.ensureScratchDir(self.init.io, dir);
                } else {
                    try std.Io.Dir.cwd().createDirPath(self.init.io, dir);
                }
            }
        };
        runParsed(self.init, &o, self.diag, self.arena) catch |err| {
            if (err != error.MemCaptureDeclined or o.mem_capture_key == null) return err;
            if (o.output) |out_path| if (std.fs.path.dirname(out_path)) |dir| {
                if (dir.len > 0) try setops.ensureScratchDir(self.init.io, dir);
            };
            o.mem_capture_key = null;
            self.diag.* = .{};
            try runParsed(self.init, &o, self.diag, self.arena);
        };
    }

    fn say(message: []const u8) void {
        diagnosticPrint("{s}", .{message});
    }
};

const StageHost = struct {
    init: std.process.Init,
    options: *const QueryOptions,
    diag: *Diag,
    arena: std.mem.Allocator,
    names: zpq.frontend.ColumnNames,
    stager: *SetopStager,

    fn host(self: *StageHost) stages.Host {
        return .{
            .ctx = self,
            .run_rewritten = runRewritten,
            .run_bound = runBound,
            .table_columns = tableColumns,
            .set_cte_dir = setCteDir,
            .set_mem_store = setMemStore,
        };
    }

    fn runRewritten(ctx: *anyopaque, sql: []const u8, preserve_required_i64: bool) anyerror!void {
        const self: *StageHost = @ptrCast(@alignCast(ctx));
        var o = self.options.*;
        o.query = sql;
        o.preserve_required_i64 = preserve_required_i64;
        o.in_stage_rewrite = true;
        unstarted(self.diag);
        try runParsed(self.init, &o, self.diag, self.arena);
    }

    fn runBound(ctx: *anyopaque, plan: *const zpq.core.expr.sql_parser.ParsedQuery) anyerror!void {
        const self: *StageHost = @ptrCast(@alignCast(ctx));
        var o = self.options.*;
        o.prebuilt = plan;
        o.in_stage_rewrite = true;
        unstarted(self.diag);
        try runParsed(self.init, &o, self.diag, self.arena);
    }

    fn tableColumns(ctx: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8 {
        const self: *StageHost = @ptrCast(@alignCast(ctx));
        return zpq.frontend.ColumnNames.of(&self.names, arena, table);
    }

    fn setCteDir(ctx: *anyopaque, dir: ?[]const u8) void {
        const self: *StageHost = @ptrCast(@alignCast(ctx));
        self.stager.cte_dir = dir;
    }

    fn setMemStore(ctx: *anyopaque, store: ?*engine.mem_stage.Store) void {
        const self: *StageHost = @ptrCast(@alignCast(ctx));
        self.stager.mem_store = store;
        self.names.mem_store = store;
    }
};

/// Each query of a staged plan binds before it runs: a refusal in its binding is a usage error (exit 2) whatever the
/// stages before it ran, or the exit class would depend on which stages a plan happens to run first.
fn unstarted(diag: *Diag) void {
    diag.execution_started = false;
}

/// How the query's text is admitted (`sql_parser.Admit`): the depth limit and the memory its parse may hold, which is
/// the query's `--max-memory`. A query of zpq's own writing (a set operation's combining query) is held to neither.
fn admission(options: *const QueryOptions, env: std.process.Environ) zpq.spine.Admit {
    if (options.internal_text) return .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } };
    return .{
        .limits = .{ .max_expression_depth = options.max_expression_depth },
        .max_memory = options.max_memory orelse zpq.core.system.discoverAvailableMemory(env),
        .knob = .flag,
    };
}

/// The options a set operation runs one of its queries into the scratch file `out` with: the user's execution
/// flags, none of their output. Only the user's own query ends the process; a branch's resources are released.
fn stageOptions(base: QueryOptions, sql: []const u8, out: []const u8, leaf: bool) QueryOptions {
    var o = base;
    o.query = sql;
    o.output = out;
    o.stage_timestamps = true;
    o.format = .parquet;
    o.limit = null;
    o.summary = false;
    o.explain = false;
    o.fsync = false;
    o.profile_out = .{};
    o.bloom_filters = .empty;
    o.exit_after = false;
    o.protect = &.{};
    o.collect_inputs = null;
    o.mem_store = null;
    o.mem_capture_key = null;
    o.internal_text = !leaf;
    // A branch may not read the file the user's query will write.
    o.refuse_output = if (leaf) base.output else null;
    o.preserve_required_i64 = false;
    o.in_stage_rewrite = base.in_stage_rewrite;
    if (!leaf) parquetInputs(&o);
    return o;
}

/// A query over scratch files: they are Parquet, whatever the user's input options say.
fn parquetInputs(o: *QueryOptions) void {
    o.input_format = .auto;
    o.csv = .{};
    o.csv_nulls = .empty;
    o.csv_types = .empty;
}

test "a set operation's scratch queries release their resources and name the output they must not read" {
    const base: QueryOptions = .{ .output = "result.parquet", .limit = 5, .summary = true };
    const leaf = stageOptions(base, "SELECT 1", "scratch/raw1.parquet", true);
    try std.testing.expect(!leaf.exit_after);
    try std.testing.expect(leaf.limit == null and !leaf.summary and leaf.format.? == .parquet);
    try std.testing.expectEqualStrings("scratch/raw1.parquet", leaf.output.?);
    try std.testing.expectEqualStrings("result.parquet", leaf.refuse_output.?);
    const over = stageOptions(base, "SELECT 1", "scratch/p2.parquet", false);
    try std.testing.expect(!over.exit_after and over.refuse_output == null);
    // The user's own query is still the one that ends the process.
    try std.testing.expect(base.exit_after);
}

/// One CLI query owns its sockets across binding, execution and retries. The pool already keys idle sockets by host.
const QueryPool = struct {
    const Pool = s3.Pool(engine.POOL_SIZE);

    gpa: std.mem.Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    pool: ?*Pool = null,

    fn deinit(self: *QueryPool) void {
        if (self.pool) |pool| {
            pool.deinit();
            self.gpa.destroy(pool);
        }
    }

    fn ensure(raw: *anyopaque, _: std.mem.Allocator, _: s3.Credentials, _: []const u8) anyerror!*Pool {
        const self: *QueryPool = @ptrCast(@alignCast(raw));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.pool) |pool| return pool;
        const pool = try self.gpa.create(Pool);
        errdefer self.gpa.destroy(pool);
        try pool.init(self.gpa);
        self.pool = pool;
        return pool;
    }
};

fn runQuery(
    init: std.process.Init,
    iter: *std.process.Args.Iterator,
    diag: *Diag,
    arena: std.mem.Allocator,
) !void {
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    var options: QueryOptions = .{};
    defer options.deinit(gpa);
    if (!try options.parse(gpa, init.io, iter)) return;
    var pool: QueryPool = .{ .gpa = gpa, .io = init.io };
    defer pool.deinit();
    var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = QueryPool.ensure };
    if (options.query != null) options.pool_registry = &registry;
    if (options.output) |out_path| {
        switch (zpq.core.remote_url.classifyAzureOpenQuery(out_path)) {
            .damaged_sas => {
                zpq.core.diag.Diag.setInput(diag, out_path, error.DamagedAzureSas);
                return error.DamagedAzureSas;
            },
            .params => {
                zpq.core.diag.Diag.setInput(diag, out_path, error.BadOutputUrl);
                return error.BadOutputUrl;
            },
            else => {},
        }
    }
    try options.checkTogether();
    if (comptime !build_options.enable_sql) if (options.query) |sql| {
        diagnosticPrint("zpq: this build has no SQL frontend — `query` ({s}) needs a build with -Dsql=true\n", .{sql});
        return error.SqlNotCompiledIn;
    };
    if (comptime build_options.enable_sql) if (options.query) |sql| {
        if (zpq.spine.update.Statement.starts(sql)) {
            var admit = admission(&options, init.minimal.environ);
            if (machine_diagnostics) admit.report = captureSqlDiagnostic;
            var stmt: zpq.spine.update.Statement = undefined;
            if (try stmt.init(gpa, sql, admit)) {
                defer stmt.deinit();
                return runUpdate(&stmt, init.io, &options, diag);
            }
        }
    };
    const asked: ?zpq.route.Engine = if (options.spine) .spine else try zpq.route.forTests(init.minimal.environ);
    const statement: zpq.route.Statement = options.statement(init.minimal.environ);
    const choice = try zpq.route.choose(gpa, asked, options.gaps(), statement, diag);
    switch (choice.engine) {
        .spine => return runSpine(init, gpa, &options, statement, diag, arena),
        .today => if (comptime zpq.route.reachesToday(QueryOptions.possible_gaps))
            return runParsed(init, &options, diag, arena)
        else
            return zpq.route.refuse(choice.because, diag),
    }
}

fn runSpine(
    init: std.process.Init,
    gpa: std.mem.Allocator,
    options: *const QueryOptions,
    statement: zpq.route.Statement,
    diag: *Diag,
    arena: std.mem.Allocator,
) !void {
    const env = init.minimal.environ;
    if (options.summary and options.profile_out.summary == .text) {
        diagnosticPrint("zpq query: --summary=json requires --profile-summary=json\n", .{});
        return error.BadArgs;
    }
    const eff_workers = if (options.parallelism > 0) options.parallelism else zpq.core.system.discoverAvailableParallelism(env);
    var profile_out = options.profile_out;
    defer profile_out.close();
    const stdout_answer = options.explain or options.output == null or std.mem.eql(u8, options.output.?, "-");
    try profile_out.checkCollisions(options.output, &.{}, if (stdout_answer) std.Io.File.stdout().handle else null);
    var profiler: ?*zpq.profile.Profiler = null;
    defer if (profiler) |p| p.destroy();
    var memory_reserve: usize = 0;
    if (profile_out.wanted()) {
        if (comptime !zpq.profile.enabled) {
            diagnosticPrint("zpq query: this build has no profiler (built with -Dprofile=false)\n", .{});
            return error.BadArgs;
        }
        try profile_out.open(init.io);
        var meta = zpq.profile.Meta.discover(env);
        meta.engine = "spine";
        meta.parallelism = eff_workers;
        meta.query = try commandLine(arena, init.minimal.args);
        const max_mem_limit = options.max_memory orelse zpq.core.system.discoverAvailableMemory(env);
        const prof_opts = zpq.profile.Options.forBudget(max_mem_limit);
        profiler = try zpq.profile.Profiler.create(gpa, prof_opts, meta);
        memory_reserve = prof_opts.reservedBytes();
    }
    var query_span = zpq.profile.Span.begin(zpq.profile.threadOf(profiler, .main));
    const BeforeSummary = struct {
        profile_out: *ProfileOut,
        profiler: *zpq.profile.Profiler,
        query_span: *zpq.profile.Span,
        gpa: std.mem.Allocator,
        io: std.Io,

        fn call(raw: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.query_span.end(.query, zpq.profile.args(.{}));
            try self.profile_out.emit(self.gpa, self.io, self.profiler);
        }
    };
    var before_ctx: BeforeSummary = if (profiler) |p| .{
        .profile_out = &profile_out,
        .profiler = p,
        .query_span = &query_span,
        .gpa = gpa,
        .io = init.io,
    } else undefined;
    var csv_opts = options.csv;
    csv_opts.nulls = options.csv_nulls.items;
    csv_opts.types = options.csv_types.items;
    var transport: zpq.spine.Transport = .{
        .gpa = gpa,
        .io = init.io,
        .env = env,
        .input_format = switch (options.input_format) {
            .auto => .auto,
            .parquet => .parquet,
            .csv => .csv,
        },
        .csv = csv_opts,
    };
    defer transport.deinit();
    try @import("spine.zig").run(gpa, init.io, .{
        .sql = if (statement.query == .sql) statement.query.sql else null,
        .flags = if (statement.query == .flags) statement.query.flags else null,
        .limit = options.limit,
        .output = options.output,
        .format = switch (options.outputFormat()) {
            .jsonl => .jsonl,
            .json => .json,
            .csv => .csv,
            .parquet => .parquet,
            .arrow => .arrow,
        },
        .codec = options.codec,
        .parquet_version = options.parquet_version,
        .compress_priority = options.compress_priority,
        .row_group = options.row_group,
        .bloom_filters_enabled = options.bloom_filters_enabled,
        .bloom_filters = options.bloom_filters.items,
        .fsync = options.fsync,
        .scan_all = options.scan_all,
        .trust_stats = options.trust_stats,
        .workers = eff_workers,
        .all_workers = options.all_workers,
        .memory = options.max_memory,
        .memory_reserve = memory_reserve,
        .admit = statement.admit,
        .explain = options.explain,
        .summary = options.summary,
        .profile_path = options.profile_out.trace_path,
        .profiler = profiler,
        .before_summary = if (profiler != null) .{ .ctx = &before_ctx, .call = BeforeSummary.call } else null,
    }, &transport, diag);
}

/// The query `options` describe. A set operation runs its branches through here too, on copies of the options.
fn runParsed(
    init: std.process.Init,
    options: *const QueryOptions,
    diag: *Diag,
    arena: std.mem.Allocator,
) !void {
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    const env = init.minimal.environ;
    const io = init.io;
    const ctx: engine.Context = .{ .gpa = gpa, .env = env, .io = io, .diag = diag, .pool_registry = options.pool_registry };
    const output = options.output;
    const explain = options.explain;
    // `COLUMNS(...)` select items are written out once per column they name, which the footer says.
    var column_schemas: engine.join.LocalSchemas = .{ .arena = arena, .ctx = ctx };
    defer column_schemas.deinit();
    const eff_threads = if (options.parallelism > 0) options.parallelism else zpq.core.system.discoverAvailableParallelism(env);
    const max_memory = options.max_memory;
    const query: ?[]const u8 = if (comptime build_options.enable_sql) if (options.query) |q| blk: {
        // A prebuilt plan was staged already: its query text is the user's, and is not dispatched again.
        if (options.prebuilt != null) break :blk q;
        var stager: SetopStager = .{
            .init = init,
            .options = options,
            .diag = diag,
            .arena = arena,
            .mem_store = options.mem_store,
            .threads = eff_threads,
        };
        var host_state: StageHost = .{
            .init = init,
            .options = options,
            .diag = diag,
            .arena = arena,
            .names = .{ .schemas = &column_schemas, .io = io, .env = env, .diag = diag, .mem_store = options.mem_store },
            .stager = &stager,
        };
        const outcome = try stages.dispatch(.{
            .gpa = gpa,
            .io = io,
            .env = env,
            .diag = diag,
            .arena = arena,
            .raw_query = q,
            .output = output,
            .explain = explain,
            .max_memory = max_memory orelse zpq.core.system.discoverAvailableMemory(env),
            .limit = options.limit,
            .internal_text = options.internal_text,
            .preserve_required_i64 = options.preserve_required_i64,
            .in_stage_rewrite = options.in_stage_rewrite,
            .admit = admission(options, env),
            .stager = stager.interface(),
            .host = host_state.host(),
            .mem_store = options.mem_store,
            .threads = eff_threads,
        });
        if (outcome.handled) return;
        break :blk outcome.query;
    } else null else options.query;
    const q: Query = .{ .init = init, .options = options, .diag = diag, .arena = arena };
    const q_str = query orelse return execute(q, null);
    // The SQL frontend is an opt-in build feature. When compiled out (`-Dsql=false`)
    // `sql_parser` is an empty stub, so its calls must sit inside a comptime-TRUE branch.
    if (comptime build_options.enable_sql) {
        return engine.sql_open.run(void, .{
            .ctx = ctx,
            .arena = arena,
            .sql = q_str,
            .prebuilt = options.prebuilt,
            .admit = admission(options, env),
            .max_memory = max_memory,
            .limit = options.limit,
            .output = if (output == null or std.mem.eql(u8, output.?, "-")) .shared else .own,
            .threads = eff_threads,
            .explain = explain,
            .stage = options.mem_capture_key != null or
                (if (output) |path| setops.isScratchName(std.fs.path.dirname(path) orelse "") else false),
            .staged = if (options.mem_store) |s| .{ .store = s, .threads = eff_threads } else null,
        }, q, execute);
    } else {
        diagnosticPrint("zpq: this build has no SQL frontend — `query` ({s}) needs a build with -Dsql=true\n", .{q_str});
        return error.SqlNotCompiledIn;
    }
}

/// One query the CLI runs, as `runParsed` takes it.
const Query = struct { init: std.process.Init, options: *const QueryOptions, diag: *Diag, arena: std.mem.Allocator };

/// Runs the query over its inputs: the bound SQL query's, or the command line's.
fn execute(q: Query, sql: ?engine.sql_open.Bound) anyerror!void {
    const init, const options, const diag, const arena = .{ q.init, q.options, q.diag, q.arena };
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    const env = init.minimal.environ;
    const io = init.io;
    var ctx: engine.Context = .{ .gpa = gpa, .env = env, .io = io, .diag = diag, .pool_registry = options.pool_registry };
    const output = options.output;
    var filter = options.filter;
    const columns_csv = options.columns_csv;
    var select = options.select;
    var aggregate = options.aggregate;
    const explain = options.explain;
    const max_memory = options.max_memory;
    const eff_threads = if (options.parallelism > 0) options.parallelism else zpq.core.system.discoverAvailableParallelism(env);
    const fsync = options.fsync;
    const codec = options.codec;
    const parquet_version = options.parquet_version;
    const compress_priority = options.compress_priority;
    const parallelism = options.parallelism;
    const scan_all = options.scan_all;
    const trust_stats = options.trust_stats;
    const cache = options.cache;
    const fast_levels = options.fast_levels;
    const unordered = options.unordered;
    const summary = options.summary;
    var limit = options.limit;
    const row_group = options.row_group;
    var group_by = options.group_by;
    var plan_source = if (sql) |b| b.plan_source else null;
    const remote_join = if (sql) |b| b.remote_join else false;
    var select_cols = options.select_cols;
    var result_order = options.result_order;
    const column_order = options.column_order;
    var profile_out = options.profile_out;
    const bloom_filters_enabled = options.bloom_filters_enabled;
    const bloom_filters = options.bloom_filters;
    var csv_opts = options.csv;
    csv_opts.nulls = options.csv_nulls.items;
    csv_opts.types = options.csv_types.items;
    var csv_report: engine.csv_write.Report = .{};

    var inputs_list: std.ArrayList([]const u8) = .empty;
    var mem_input_tbl: ?*engine.mem_stage.MemTable = null;
    if (sql) |b| {
        // Without the parser nobody binds a query, and what it parses to has no fields.
        if (comptime !build_options.enable_sql) return error.SqlNotCompiledIn;
        filter = b.pq.filter_str;
        select = b.pq.select_str;
        aggregate = b.pq.aggregate_str;
        group_by = b.pq.group_by_str;
        select_cols = b.pq.select_cols;
        result_order = b.pq.result_order;
        if (limit == null) if (result_order.limit) |n| {
            limit = @intCast(n);
        };
        mem_input_tbl = b.mem_table;
    } else for (options.inputs_raw.items) |pat| {
        // Glob patterns (`data/*.parquet`) expand sorted within each pattern; literal paths pass through.
        const matches = try expandGlob(arena, io, pat, env, diag);
        if (matches.len == 0) {
            diagnosticPrint("zpq query: no files matched: {s}\n", .{zpq.core.remote_url.stripQuery(pat)});
            return error.NoMatches;
        }
        for (matches) |m| try inputs_list.append(arena, m);
    }
    const inputs = if (sql) |b| b.inputs else inputs_list.items;
    if (options.collect_inputs) |list| if (mem_input_tbl == null) for (inputs) |p| try list.append(arena, p);
    if (options.refuse_output) |out| if (mem_input_tbl == null) for (inputs) |in| {
        if (zpq.core.remote_url.isRemoteUrl(in)) continue;
        if (local_fs.sameFile(in, out) catch false) {
            diagnosticPrint("zpq query: input and output must be different files\n", .{});
            return error.BadArgs;
        }
    };
    const fmt = options.outputFormat();

    // Fast path for staged intermediate outputs targeting `mem_store` (zero scratch files created on disk).
    if (options.mem_capture_key) |cap_key| if (options.mem_store) |store| if (!explain and fmt == .parquet and aggregate == null and group_by == null) {
        if (mem_input_tbl) |src_tbl| {
            const proj_args: engine.QueryArgs = .{
                .inputs = inputs,
                .plan_source = plan_source,
                .stage_timestamps = options.stage_timestamps,
                .filter = filter,
                .select = select,
                .parallelism = parallelism,
                .trust_stats = trust_stats,
                .max_memory = store.budget.available(),
                .row_order = .of(result_order),
                .diag = diag,
            };
            if (try engine.mem_stage.tryProjectToMemTable(store, src_tbl, cap_key, proj_args, eff_threads)) return;
            // Unsupported projection over MemTable (e.g. computed expr or ORDER BY): materialize source and continue to disk.
            _ = try store.materializeToDisk(io, inputs[0], eff_threads);
            mem_input_tbl = null;
        } else {
            const stage_args: engine.QueryArgs = .{
                .inputs = inputs,
                .plan_source = plan_source,
                .stage_timestamps = options.stage_timestamps,
                .filter = filter,
                .columns = if (columns_csv) |csv| try splitCsv(arena, csv) else null,
                .select = select,
                .parallelism = parallelism,
                .scan_all = scan_all,
                .trust_stats = trust_stats,
                .cache = cache,
                .fast_levels = fast_levels,
                .unordered = unordered,
                .max_memory = store.budget.available(),
                .max_memory_explicit = max_memory,
                .row_order = .of(result_order),
                .input_format = options.input_format,
                .csv = csv_opts,
                .diag = diag,
            };
            if (limit == null and result_order.offset == 0 and result_order.rows.len == 0) {
                if (try engine.mem_stage.tryLoadSimpleSelect(ctx, store, cap_key, stage_args, eff_threads)) return;
            } else if (try engine.csv_write.csvInput(stage_args) == null) {
                var capture: engine.mem_stage.Capture = .{ .store = store, .key = cap_key };
                defer capture.deinit();
                var cap_args = stage_args;
                cap_args.mem_capture = &capture;
                const dummy_fd: local_fs.fd_t = if (@import("builtin").os.tag == .windows) std.Io.File.stdout().handle else 1;
                _ = try engine.runPrintTo(ctx, cap_args, .parquet, limit, dummy_fd, @intCast(result_order.offset));
                return;
            }
        }
        // Disk fallback for staged output: ensure scratch directory exists before `publication.prepare`.
        if (output) |out_path| if (std.fs.path.dirname(out_path)) |dir| {
            if (dir.len > 0) try setops.ensureScratchDir(io, dir);
        };
    } else if (output) |out_path| if (std.fs.path.dirname(out_path)) |dir| {
        if (dir.len > 0) try setops.ensureScratchDir(io, dir);
    };
    const print_format: engine.PrintFormat = switch (fmt) {
        .arrow, .jsonl => .jsonl,
        .csv => .csv,
        .json => .json,
        .parquet => .parquet,
    };
    const to_stdout = output == null or std.mem.eql(u8, output.?, "-");
    if (bloom_filters.items.len > 0 and (fmt != .parquet or limit != null or result_order.offset != 0)) {
        diagnosticPrint("zpq query: --bloom-filter requires unlimited Parquet output\n", .{});
        return error.BadArgs;
    }
    if (!explain and (fmt == .parquet or fmt == .arrow) and to_stdout and try std.Io.File.stdout().isTty(io)) {
        diagnosticPrint("zpq query: refusing to write {s} to a terminal\n", .{if (fmt == .arrow) "Arrow" else "Parquet"});
        return error.BadArgs;
    }
    if (summary and profile_out.summary == .text) {
        diagnosticPrint("zpq query: --summary=json requires --profile-summary=json\n", .{});
        return error.BadArgs;
    }
    if (plan_source == null and (aggregate != null or group_by != null)) {
        const flags_order: zpq.core.expr.ast.ResultOrder = if (group_by != null)
            .{ .limit = if (limit) |n| @intCast(n) else null }
        else
            .{};
        const parsed = try arena.create(zpq.core.meaning.ParsedQuery);
        parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(arena, .{
            .aggregate = aggregate,
            .group_by = group_by,
            .filter = filter,
            .column_order = column_order,
            .result_order = flags_order,
            .rules = zpq.core.meaning.Rules.flags,
        });
        plan_source = engine.meaning_plan.source(parsed);
    }
    const protected = if (options.protect.len == 0) inputs else try std.mem.concat(arena, []const u8, &.{ inputs, options.protect });
    const stdout_answer = explain or to_stdout;
    try profile_out.checkCollisions(if (to_stdout) null else output, protected, if (stdout_answer) std.Io.File.stdout().handle else null);
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = fsync };
    defer publication.abort();
    const engine_output = if (explain) output else if (to_stdout) null else publication.prepare(io, output, protected) catch |err| {
        switch (err) {
            error.InputOutputSame => diagnosticPrint("zpq query: input and output must be different files\n", .{}),
            error.OutputNotRegular => diagnosticPrint("zpq query: output must be a regular file\n", .{}),
            else => return err,
        }
        return error.BadArgs;
    };
    const max_mem_limit = max_memory orelse zpq.core.system.discoverAvailableMemory(env);

    var profiler: ?*zpq.profile.Profiler = null;
    defer if (profiler) |p| p.destroy();
    // The profile's buffers come out of the query's budget, sized to it (`profile.Options.forBudget`).
    var engine_max_mem = max_mem_limit;
    // A failed query leaves no partial trace behind, and an earlier trace at the path untouched.
    defer profile_out.close();
    if (profile_out.wanted()) {
        if (comptime !zpq.profile.enabled) {
            diagnosticPrint("zpq query: this build has no profiler (built with -Dprofile=false)\n", .{});
            return error.BadArgs;
        }
        // Before the query, so an unwritable path costs nothing and a query that succeeds exits 0.
        try profile_out.open(io);
        var meta = zpq.profile.Meta.discover(env);
        meta.engine = zpq.route.nameForTests(.today);
        meta.query = try commandLine(arena, init.minimal.args);
        const opts = zpq.profile.Options.forBudget(max_mem_limit);
        profiler = try zpq.profile.Profiler.create(gpa, opts, meta);
        engine_max_mem = max_mem_limit -| opts.reservedBytes();
    }

    if (explain) {
        if (aggregate == null and group_by == null) {
            diagnosticPrint("zpq query: --explain requires an aggregate or GROUP BY query\n", .{});
            return error.BadArgs;
        }
        const explain_args: engine.QueryArgs = .{
            .inputs = inputs,
            .plan_source = plan_source,
            .replicated_join_limit = if (remote_join) engine_max_mem else null,
            .remote_footers = if (sql) |b| b.remote_footers else null,
            .remote_read_policies = if (sql) |b| b.remote_read_policies else null,
            .output = if (fmt == .parquet) engine_output orelse "-" else null,
            .typed_answer = fmt == .parquet,
            .text_output = if (fmt != .parquet and fmt != .arrow) .{ .format = print_format } else null,
            .filter = filter,
            .parallelism = parallelism,
            .scan_all = scan_all,
            .trust_stats = trust_stats,
            .cache = cache,
            .fast_levels = fast_levels,
            .unordered = unordered,
            .max_memory = engine_max_mem,
            .select_cols = select_cols,
            .row_order = .of(result_order),
            .diag = diag,
            .profiler = profiler,
            .input_format = options.input_format,
            .csv = csv_opts,
        };
        var ws: StdoutWriter = if (@import("builtin").os.tag == .windows) .{} else .{ .fd = 1 };
        defer ws.flush() catch {};
        // A CSV input's aggregate folds during the parse (`csv_agg`): its own plan, not a Parquet scan's.
        if (try engine.csv_write.csvInput(explain_args)) |path| {
            try (try engine.csv_agg.explain(ctx, arena, explain_args, path)).writeJson(&ws);
            try ws.flush();
            if (profiler) |p| try profile_out.emit(gpa, io, p);
            return;
        }
        const explanation = try engine.explainAggregate(ctx, arena, explain_args);
        try engine.writeAggregateExplanationJson(&ws, explanation);
        try ws.flush();
        if (profiler) |p| try profile_out.emit(gpa, io, p);
        return;
    }

    // Reserve space for the converted batch while the scan still owns its source columns.
    const ipc_budget = engine_max_mem / 8;
    if (fmt == .arrow) engine_max_mem -= ipc_budget;
    var ipc: @import("arrow_ipc.zig").Stream = .{
        .arena = arena,
        .cap = ipc_budget,
        .diag = diag,
        .writer = .{ .fd = if (fmt != .arrow or to_stdout) std.Io.File.stdout().handle else publication.fd orelse return error.BadOutputUrl },
    };
    errdefer if (fmt == .arrow and to_stdout) ipc.abort();
    const group_pipe = if (options.mem_store) |s| if (options.mem_capture_key) |key| s.pipeFor(key) else null else null;
    const query_args: engine.QueryArgs = .{
        .columnar_sink = if (fmt == .arrow) ipc.sink() else null,
        .inputs = inputs,
        .plan_source = plan_source,
        .replicated_join_limit = if (remote_join) engine_max_mem else null,
        .remote_footers = if (sql) |b| b.remote_footers else null,
        .remote_read_policies = if (sql) |b| b.remote_read_policies else null,
        .output = if (fmt == .parquet) engine_output orelse "-" else null,
        .output_fd = if (fmt == .parquet) (if (to_stdout) (if (@import("builtin").os.tag == .windows) std.Io.File.stdout().handle else 1) else publication.fd) else null,
        .stage_timestamps = options.stage_timestamps,
        .output_restartable = fmt == .parquet and !to_stdout and publication.fd != null,
        .typed_answer = fmt == .parquet,
        .text_output = if (fmt != .parquet and fmt != .arrow) .{
            .format = print_format,
            .fd = if (to_stdout) (if (@import("builtin").os.tag == .windows) std.Io.File.stdout().handle else 1) else publication.fd orelse return error.BadOutputUrl,
        } else null,
        .quiet_diagnostics = machine_diagnostics,
        .group_sink = if (group_pipe) |p| p.sink(if (plan_source) |ps| ps.order else .{}) else null,
        .empty_scalar = group_by == null and (limit == 0 or (if (plan_source) |ps| ps.order.offset else result_order.offset) > 0),
        .filter = filter,
        .columns = if (columns_csv) |csv| try splitCsv(arena, csv) else null,
        .select = select,
        .codec = codec,
        .parquet_version = parquet_version,
        .compress_priority = compress_priority,
        .parallelism = parallelism,
        .scan_all = scan_all,
        .trust_stats = trust_stats,
        .cache = cache,
        .fast_levels = fast_levels,
        .unordered = unordered,
        .max_memory = engine_max_mem,
        .max_memory_explicit = max_memory,
        .row_group = row_group,
        .select_cols = select_cols,
        .row_order = .of(result_order),
        .bloom_filters = bloom_filters.items,
        .bloom_filters_enabled = bloom_filters_enabled,
        .input_format = options.input_format,
        .csv = csv_opts,
        .csv_report = &csv_report,
        .csv_report_alloc = arena,
        .diag = diag,
        .profiler = profiler,
    };
    ctx.exit_after = options.exit_after;
    const started = nowMonoNs();
    var rows: usize = 0;
    var stats: SummaryStats = .{};
    var output_started_ns: i64 = 0;
    var text_bytes_out: u64 = 0;
    if (aggregate != null or group_by != null) {
        var handled_mem = false;
        if (mem_input_tbl) |tbl| {
            if (try engine.mem_stage.tryExecuteScalarAgg(ctx, options.mem_store.?, tbl, query_args)) |ar_val| {
                var ar = ar_val;
                defer ar.deinit(gpa);
                const answer = ar.output;
                rows = if (query_args.empty_scalar) 0 else answer.rowCount();
                output_started_ns = ar.timings.output_started_ns;
                if (fmt != .parquet) text_bytes_out = ar.bytes_out;
                stats = .{ .aggregate = true, .rows_in = ar.rows_in, .rows_scanned = ar.rows_scanned, .rows_matched = ar.rows_matched, .bytes_in = ar.bytes_in, .bytes_out = if (fmt == .parquet) ar.bytes_out else text_bytes_out, .files_in = ar.files_in, .row_groups_in = ar.row_groups_in, .row_groups_pruned = ar.row_groups_pruned, .row_groups_full_match = ar.row_groups_full_match, .cols_stat_pruned = ar.cols_stat_pruned, .membership = ar.membership, .timings = ar.timings };
                handled_mem = true;
            } else {
                _ = try options.mem_store.?.materializeToDisk(io, inputs[0], eff_threads);
                mem_input_tbl = null;
            }
        }
        if (!handled_mem) {
            var result = try engine.runQuery(ctx, query_args);
            defer result.deinit(gpa);
            // The query that reads this stage took its groups: there is no file to publish.
            if (group_pipe) |p| if (p.answer != null) return;
            const ar = result.aggregate;
            const answer = ar.output;
            rows = if (query_args.empty_scalar) 0 else answer.rowCount();
            output_started_ns = ar.timings.output_started_ns;
            if (fmt != .parquet) text_bytes_out = ar.bytes_out;
            stats = .{ .aggregate = true, .rows_in = ar.rows_in, .rows_scanned = ar.rows_scanned, .rows_matched = ar.rows_matched, .bytes_in = ar.bytes_in, .bytes_out = if (fmt == .parquet) ar.bytes_out else text_bytes_out, .files_in = ar.files_in, .row_groups_in = ar.row_groups_in, .row_groups_pruned = ar.row_groups_pruned, .row_groups_full_match = ar.row_groups_full_match, .cols_stat_pruned = ar.cols_stat_pruned, .membership = ar.membership, .timings = ar.timings };
        }
    } else if (fmt == .parquet and limit == null and result_order.offset == 0 and result_order.rows.len == 0) {
        var handled_mem = false;
        if (mem_input_tbl) |tbl| if (query_args.output_fd) |out_fd| {
            if (try engine.mem_stage.tryWriteParquetFinal(ctx, options.mem_store.?, tbl, query_args, out_fd)) |result| {
                rows = @intCast(result.rows_matched);
                output_started_ns = result.timings.output_started_ns;
                stats = .{ .rows_in = result.rows_in, .rows_scanned = result.rows_scanned, .rows_matched = result.rows_matched, .bytes_in = result.bytes_in, .bytes_out = result.bytes_out, .files_in = result.files_in, .row_groups_in = result.row_groups_in, .row_groups_pruned = result.row_groups_pruned, .membership = result.membership, .timings = result.timings, .codec = result.codec };
                handled_mem = true;
            } else {
                _ = try options.mem_store.?.materializeToDisk(io, inputs[0], eff_threads);
                mem_input_tbl = null;
            }
        };
        if (!handled_mem) {
            if (mem_input_tbl != null) {
                _ = try options.mem_store.?.materializeToDisk(io, inputs[0], eff_threads);
                mem_input_tbl = null;
            }
            const result = (try engine.runQuery(ctx, query_args)).write;
            rows = @intCast(result.rows_matched);
            output_started_ns = result.timings.output_started_ns;
            stats = .{ .rows_in = result.rows_in, .rows_scanned = result.rows_scanned, .rows_matched = result.rows_matched, .bytes_in = result.bytes_in, .bytes_out = result.bytes_out, .files_in = result.files_in, .row_groups_in = result.row_groups_in, .row_groups_pruned = result.row_groups_pruned, .membership = result.membership, .timings = result.timings, .codec = result.codec };
            if (csv_report.chunks > 0) stats.csv = &csv_report;
        }
    } else {
        if (mem_input_tbl != null) {
            _ = try options.mem_store.?.materializeToDisk(io, inputs[0], eff_threads);
            mem_input_tbl = null;
        }
        if (!to_stdout and zpq.core.remote_url.isRemoteUrl(engine_output.?)) {
            diagnosticPrint("zpq query: this output format does not support remote destinations\n", .{});
            return error.BadArgs;
        }
        const fd: local_fs.fd_t = if (to_stdout) (if (@import("builtin").os.tag == .windows) std.Io.File.stdout().handle else 1) else publication.fd orelse return error.BadOutputUrl;
        const printed = try engine.runPrintTo(ctx, query_args, print_format, limit, fd, @intCast(result_order.offset));
        rows = printed.rows;
        output_started_ns = printed.timings.output_started_ns;
        stats = .{ .rows_in = @intCast(printed.rows_in), .rows_scanned = @intCast(printed.rows_scanned), .rows_matched = @intCast(printed.rows_matched), .bytes_out = printed.bytes_out, .files_in = inputs.len, .row_groups_in = printed.row_groups_in, .row_groups_pruned = printed.row_groups_pruned, .membership = printed.membership, .timings = printed.timings };
    }
    if (fmt == .arrow) {
        try ipc.finish();
        rows = ipc.rows;
        stats.bytes_out = ipc.writer.bytes_written;
        output_started_ns = ipc.writer.output_started_ns;
    }
    if (output_started_ns == 0) output_started_ns = nowMonoNs();
    try publication.commit(io);
    const published_ns = nowMonoNs();
    if (fmt == .parquet and (aggregate != null or group_by != null or limit != null or result_order.offset != 0))
        stats.codec = codec orelse .SNAPPY;
    stats.codec_applicable = fmt == .parquet;
    stats.output_ns = @intCast(published_ns - output_started_ns);
    const total_ns = nowMonoNs() - started;
    if (profiler) |p| try profile_out.emit(gpa, io, p);
    stats.max_memory = engine_max_mem;
    if (summary) try writeSummary(if (to_stdout) null else output, rows, stats, total_ns);
}

/// `COL:TYPE[,COL:TYPE...]`; a DECIMAL(p,s)'s comma is inside its parentheses.
fn parseCsvTypes(
    gpa: std.mem.Allocator,
    spec: []const u8,
    out: *std.ArrayList(engine.csv_write.Options.Pinned),
) !void {
    var depth: usize = 0;
    var start: usize = 0;
    for (spec, 0..) |c, i| {
        if (c == '(') depth += 1;
        if (c == ')') depth -|= 1;
        if ((c == ',' and depth == 0) or i + 1 == spec.len) {
            const item = std.mem.trim(u8, spec[start..if (c == ',' and depth == 0) i else i + 1], " ");
            start = i + 1;
            const colon = std.mem.lastIndexOfScalar(u8, item, ':') orelse return error.BadArgs;
            const t = zpq.core.csv.types.parseName(std.mem.trim(u8, item[colon + 1 ..], " ")) orelse return error.BadArgs;
            if (colon == 0) return error.BadArgs;
            try out.append(gpa, .{ .column = item[0..colon], .type = t });
        }
    }
    if (out.items.len == 0) return error.BadArgs;
}

fn runUpdate(stmt: *zpq.spine.update.Statement, io: std.Io, options: *const QueryOptions, diag: *Diag) !void {
    const started = nowMonoNs();
    if (options.format != null or options.limit != null or options.explain or options.codec != null or
        options.bloom_filters.items.len > 0 or options.profile_out.wanted())
    {
        diagnosticPrint("zpq query: UPDATE refuses --format, --limit, --explain, --codec, --bloom-filter, --profile and --profile-summary: its output is the edited file (-o, --fsync/--no-fsync, --max-memory and --summary=json apply)\n", .{});
        return error.BadArgs;
    }
    const output = options.output;
    if (output) |o| if (std.mem.eql(u8, o, "-")) {
        diagnosticPrint("zpq query: UPDATE writes a file; -o - names none\n", .{});
        return error.BadArgs;
    };
    var problem: zpq.spine.update.Problem = .{};
    stmt.programs.diag = diag;
    const s = zpq.spine.update.run(stmt, io, .{
        .output = output,
        .fsync = options.fsync,
        .scan_all = options.scan_all,
    }, &problem) catch |err| {
        switch (err) {
            error.SubqueryNotSupported => diagnosticPrint("sql: subqueries are not supported yet\n", .{}),
            error.WindowNotSupported => diagnosticPrint("sql: window functions are not supported yet\n", .{}),
            error.AggregateInWhere => diagnosticPrint("sql: aggregates are not allowed in WHERE\n", .{}),
            else => {},
        }
        if (problem.len > 0) {
            diagnosticPrint("zpq query: {s}\n", .{problem.text()});
            // A refusal is a usage error (exit 2); a publication that failed half-way is not, and says where things are.
            return switch (err) {
                error.RollbackFailed, error.UpdateDirectorySyncFailed => err,
                else => error.BadArgs,
            };
        }
        return err;
    };
    if (!options.summary) return;
    const elapsed = nowMonoNs() - started;
    var w: StdoutWriter = .{ .fd = std.Io.File.stderr().handle };
    try w.writeAll("{\"type\":\"summary\",\"ok\":true,\"statement\":\"update\",\"output\":");
    if (s.unchanged) try w.writeAll("null") else {
        try w.writeByte('"');
        try engine.writeRedactedJsonString(&w, zpq.core.remote_url.stripQuery(output orelse stmt.parsed.target));
        try w.writeByte('"');
    }
    try w.print(",\"rows_in\":{d},\"row_groups_pruned\":{d},\"rows_matched\":{d},\"values_changed\":{d},\"pages_rewritten\":{d},\"bytes_out\":{d}", .{
        s.rows_in, s.row_groups_pruned, s.rows_matched, s.values_changed, s.pages_rewritten, s.bytes_out,
    });
    if (!s.unchanged) {
        try writeByteCopy(&w, s.copied_bytes, s.kernel_bytes, s.pad_bytes);
    }
    try w.print(",\"total_ms\":{d},\"total_us\":{d}}}\n", .{
        @divTrunc(elapsed, std.time.ns_per_ms), @divTrunc(elapsed, std.time.ns_per_us),
    });
    try w.flush();
}

const SummaryStats = struct {
    /// An aggregate: its workers' third phase folds rows into aggregates, where a write's or a row output's encodes.
    aggregate: bool = false,
    output_ns: u64 = 0,
    rows_in: i64 = 0,
    rows_scanned: i64 = 0,
    rows_matched: i64 = 0,
    bytes_in: u64 = 0,
    bytes_out: u64 = 0,
    files_in: usize = 0,
    row_groups_in: usize = 0,
    row_groups_pruned: usize = 0,
    row_groups_full_match: usize = 0,
    cols_stat_pruned: usize = 0,
    membership: zpq.core.filter.membership.Stats = .{},
    timings: engine.Timings = .{},
    codec: ?schema.CompressionCodec = null,
    codec_applicable: bool = false,
    /// A CSV input's report, when the input was CSV.
    csv: ?*const engine.csv_write.Report = null,
    /// The effective budget the query ran with: `--max-memory` or the discovered default, less what a profile and an
    /// Arrow stream reserve from it. `--explain` prints the same number.
    max_memory: usize = 0,
};

/// A CSV input's `"csv"` object: how it was read, the restarts its types and its budget took, and the types written.
fn writeCsvSummary(w: anytype, r: *const engine.csv_write.Report) !void {
    const read: []const u8 = if (r.io) |c| @tagName(c.mode) else "mmap";
    try w.print("\"csv\":{{\"read\":\"{s}\",\"chunks\":{d},\"restarts\":{d},\"narrowed\":{d},\"widened\":[", .{
        read, r.chunks, r.restarts, r.narrowed,
    });
    var first = true;
    for (r.widened, 0..) |wd, i| if (wd and i < r.names.len) {
        if (!first) try w.writeByte(',');
        first = false;
        try w.writeByte('"');
        try engine.writeJsonString(w, r.names[i]);
        try w.writeByte('"');
    };
    try w.writeAll("],\"types\":{");
    for (r.names, r.types, 0..) |n, t, i| {
        if (i > 0) try w.writeByte(',');
        var buf: [64]u8 = undefined;
        try w.writeByte('"');
        try engine.writeJsonString(w, n);
        try w.print("\":\"{s}\"", .{t.name(&buf)});
    }
    try w.writeAll("}},");
}

fn writeSummary(output: ?[]const u8, rows: usize, s: SummaryStats, elapsed: i64) !void {
    var w: StdoutWriter = .{ .fd = std.Io.File.stderr().handle };
    try writeSummaryTo(&w, output, rows, s, elapsed);
    try w.flush();
}

fn writeSummaryTo(w: anytype, output: ?[]const u8, rows: usize, s: SummaryStats, elapsed: i64) !void {
    try w.print("{{\"type\":\"summary\",\"ok\":true,\"rows\":{d},\"output\":", .{rows});
    if (output) |path| {
        try w.writeByte('"');
        try engine.writeRedactedJsonString(w, zpq.core.remote_url.stripQuery(path));
        try w.writeByte('"');
    } else try w.writeAll("null");
    try w.print(",\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"bytes_in\":{d},\"bytes_out\":{d},\"files_in\":{d},\"row_groups_in\":{d},\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":{d},\"codec\":", .{
        s.rows_in,  s.rows_scanned,  s.rows_matched,      s.bytes_in,              s.bytes_out,
        s.files_in, s.row_groups_in, s.row_groups_pruned, s.row_groups_full_match, s.cols_stat_pruned,
    });
    if (s.codec) |codec| try w.print("\"{s}\",", .{@tagName(codec)}) else try w.writeAll(if (s.codec_applicable) "\"MIXED\"," else "null,");
    if (s.csv) |r| try writeCsvSummary(w, r);
    try engine.writeMembershipJson(w, s.membership);
    const c = s.timings.core;
    try w.writeAll(",\"paths\":");
    try c.paths.writeJson(w);
    try w.print(",\"max_memory\":{d},\"funded_workers\":{d}", .{ s.max_memory, c.funded_workers });
    if (c.copied_bytes > 0) try writeByteCopy(w, c.copied_bytes, c.kernel_bytes, c.pad_bytes);
    // Wall-clock phases run one after another (S3 reads also continue under the scan) and sum to at most total_ms.
    // Worker phases are summed over every worker, so with N workers they can reach N times the scan's wall time.
    const ms = std.time.ns_per_ms;
    try w.print(",\"total_ms\":{d},\"total_us\":{d},\"output_us\":{d},\"wall_ms\":{{\"open\":{d},\"parse\":{d},\"scan\":{d},\"footer\":{d}}},\"worker_ms\":{{\"decode\":{d},\"filter\":{d},\"fold\":{d},\"encode\":{d},\"sink\":{d}}}", .{
        @divTrunc(elapsed, std.time.ns_per_ms),   @divTrunc(elapsed, std.time.ns_per_us),   s.output_ns / std.time.ns_per_us,
        s.timings.read_ns / ms,                   s.timings.parse_ns / ms,                  s.timings.decode_wall_ns / ms,
        s.timings.footer_ns / ms,                 c.decode_ns / ms,                         c.eval_ns / ms,
        if (s.aggregate) c.encode_ns / ms else 0, if (s.aggregate) 0 else c.encode_ns / ms, c.sink_ns / ms,
    });
    try zpq.route.writeNameForTests(w, .today);
    try w.writeAll("}\n");
}

/// What only a query, an option or a URL is refused for, and only before the query starts. Every other error exits
/// with 1: it is about a file, a value or the memory, or a running query can end with it too.
const refusals = [_][]const u8{
    "BadArgs",                      "NoInputs",                    "NoMatches",             "SqlNotCompiledIn",             "UnknownColumn",               "UnknownFunction",
    "UnknownAggFunc",               "WrongArity",                  "EmptyExpr",             "EmptyAggregate",               "EmptyColumnList",             "UnexpectedChar",
    "UnexpectedEnd",                "BadNumber",                   "UnterminatedString",    "TypeMismatch",                 "ExpectedLParen",              "ExpectedRParen",
    "ExpectedIdentifier",           "ExpectedWhere",               "ExpectedAggFunc",       "StarOnlyValidInCount",         "TrailingTokens",              "BadAggArg",
    "AggregateMutexWithSelect",     "DuplicateOutputColumn",       "AmbiguousOutputColumn", "AmbiguousColumn",              "ExpressionTooDeep",           "GroupKeyAliasRequired",
    "SqlParseError",                "OrderByNotSupported",         "LimitNotSupported",     "DistinctNotSupported",         "HavingNotSupported",          "MixedSelectNotSupported",
    "UnsupportedStatement",         "SubqueryNotSupported",        "WindowNotSupported",    "ColumnMustBeGrouped",          "BadOutputUrl",                "DamagedAzureSas",
    "BadOperator",                  "BadValue",                    "BloomFilterNeedsRows",  "BloomFilterUnsupportedColumn", "Unsigned64Operand",           "NullableNotSupported",
    "NestedNotSupported",           "NestedRowOutputNotSupported", "UnbalancedParentheses", "FilterTooDeep",                "AggregateInGroupBy",          "HavingTypeMismatch",
    "UnsupportedCase",              "UnsupportedType",             "DecimalScaleTooLarge",  "AvgDecimalScaleTooLarge",      "MissingOutputOrAggregate",    "SelectAliasRequired",
    "ColumnsNotSupported",          "ColumnsNoMatch",              "ColumnsExcludeMissing", "WindowArgumentType",           "MultipleStatements",          "CteNotSupported",
    "AggregateInWhere",             "WindowRangeKey",              "WindowRangeCast",       "MissingFromClause",            "MissingTableName",            "UnsupportedFromClause",
    "UnsupportedAggType",           "UnsupportedCoalesce",         "UnsupportedColumnType", "UnlabelledColumn",             "INT96ReencodeNotSupported",   "NestedReencodeNotSupported",
    "NestedFilterNotSupported",     "ModuloNotSupported",          "ExpressionInPredicate", "NestedColumnSelected",         "NestedAggregateNotSupported", "NestedGroupKeyNotSupported",
    "UnsupportedDatePart",          "InvalidRegex",                "UnsupportedRegex",      "RegexTooBig",                  "TypedLiteralColumn",          "BadInterval",
    "IntervalNotSupported",         "TemporalOutOfRange",          "IlikePatternNotAscii",  "PostAggNotSupported",          "UpdateWithoutWhere",          "UnparseError",
    "SetOperationAll",              "SetOperationByName",          "SetOperationOrder",     "SetOperationNesting",          "InputOutputSame",             "OutputNotRegular",
    "NoFiles",                      "GroupingSetsKey",             "GroupingSetsDistinct",  "GroupingSetsNesting",          "GroupingSetsGrouping",        "GroupingSetsTooMany",
    "CteRecursive",                 "CteDuplicate",                "CteCircular",           "LateralNotSupported",          "JoinRowsNotSupported",        "JoinRowsShape",
    "StarWithItemsNotSupported",    "GroupingSetsQualify",         "QueryTooDeep",          "PostAggregateTooDeep",         "UnsupportedQuery",            "UnsupportedFormat",
    "UnsupportedColumn",            "UnsupportedStep",             "BadSetting",            "JoinKeyType",                  "JoinKeyTypeMismatch",         "UnsupportedJoin",
    "UnsupportedAggregate",         "FloatArithmeticComparison",   "SetOperationColumns",   "SetOperationTypes",            "WindowDefaultType",           "WindowTimestampDefault",
    "BadS3Url",                     "JoinMultiFileBuild",          "JoinNotLocal",          "CsvJoinNotSupported",          "UnknownEngine",               "CsvRemoteInput",
    "ArrowLogicalTypeNotSupported",
};

fn queryExitCode(err: anyerror, execution_started: bool) u8 {
    if (err == error.BrokenPipe) return 141;
    if (execution_started) return 1;
    for (refusals) |name| if (std.mem.eql(u8, name, @errorName(err))) return 2;
    return 1;
}

/// Where `--profile` and `--profile-summary` send a finished profile.
const ProfileOut = struct {
    trace_path: ?[]const u8 = null,
    summary: ?Format = null,
    /// A new file beside `trace_path`, created by `open` before the query runs. It replaces `trace_path` only once the
    /// trace is written whole, so a failed query leaves an earlier trace there as it was.
    trace_fd: ?local_fs.fd_t = null,
    tmp_buf: [std.fs.max_path_bytes]u8 = undefined,
    tmp_len: usize = 0,

    const Format = enum { text, json };

    fn wanted(self: ProfileOut) bool {
        return self.trace_path != null or self.summary != null;
    }

    fn checkCollisions(self: ProfileOut, output: ?[]const u8, inputs: []const []const u8, stdout_fd: ?local_fs.fd_t) !void {
        const trace = self.trace_path orelse return;
        if (output) |out| if (!std.mem.eql(u8, out, "-") and zpq.output_publication.sameLocalTarget(trace, out)) {
            diagnosticPrint("zpq query: --profile and --output must be different files\n", .{});
            return error.BadArgs;
        };
        if (stdout_fd) |fd| if (zpq.output_publication.sameRegularFdTarget(fd, trace)) {
            diagnosticPrint("zpq query: --profile and stdout must be different files\n", .{});
            return error.BadArgs;
        };
        for (inputs) |inp| if (zpq.output_publication.sameLocalTarget(trace, inp)) {
            diagnosticPrint("zpq query: --profile and input must be different files\n", .{});
            return error.BadArgs;
        };
    }

    fn open(self: *ProfileOut, io: std.Io) !void {
        const path = self.trace_path orelse return;
        const display_path = zpq.core.remote_url.stripQuery(path);
        // The trace replaces what is at its path only after the query, so anything a rename can't sensibly replace is
        // refused now, before the query has side effects. An unwritable directory fails creating the temporary below.
        if (std.Io.Dir.cwd().statFile(io, path, .{})) |st| {
            if (st.kind != .file) {
                const why = if (st.kind == .directory) "IsDir" else "NotAFile";
                diagnosticPrint("zpq query: cannot write profile {s}: {s}\n", .{ display_path, why });
                return error.BadArgs;
            }
        } else |err| switch (err) {
            error.FileNotFound => {},
            else => {
                diagnosticPrint("zpq query: cannot write profile {s}: {s}\n", .{ display_path, @errorName(err) });
                return error.BadArgs;
            },
        }
        const pid: u32 = if (@import("builtin").os.tag == .windows)
            std.os.windows.GetCurrentProcessId()
        else
            @bitCast(std.posix.system.getpid());
        const tmp = std.fmt.bufPrint(&self.tmp_buf, "{s}.{d}.zpq-tmp", .{ path, pid }) catch {
            diagnosticPrint("zpq query: cannot write profile {s}: NameTooLong\n", .{display_path});
            return error.BadArgs;
        };
        self.trace_fd = local_fs.createNewFile(tmp) catch |err| {
            diagnosticPrint("zpq query: cannot write profile {s}: {s}\n", .{ display_path, @errorName(err) });
            return error.BadArgs;
        };
        self.tmp_len = tmp.len;
    }

    fn tmpPath(self: *const ProfileOut) []const u8 {
        return self.tmp_buf[0..self.tmp_len];
    }

    /// Drop a trace not yet written whole: its temporary file goes, and `trace_path` is left as it was.
    fn close(self: *ProfileOut) void {
        const fd = self.trace_fd orelse return;
        local_fs.close(fd);
        self.trace_fd = null;
        local_fs.removeFile(self.tmpPath());
    }

    /// The trace streams to its file, never held whole in memory, and replaces `trace_path` once complete; the
    /// summary, a few KB, goes to stderr.
    fn emit(self: *ProfileOut, gpa: std.mem.Allocator, io: std.Io, p: *zpq.profile.Profiler) !void {
        p.finish();
        if (self.trace_fd) |fd| {
            const file: std.Io.File = .{ .handle = fd, .flags = .{ .nonblocking = false } };
            var buf: [64 * 1024]u8 = undefined;
            var fw = file.writerStreaming(io, &buf);
            const wrote = if (p.writeTrace(gpa, &fw.interface)) fw.interface.flush() else |err| err;
            wrote catch |err| {
                const why = if (fw.err) |e| @errorName(e) else @errorName(err);
                diagnosticPrint("zpq query: cannot write profile {s}: {s}\n", .{ zpq.core.remote_url.stripQuery(self.trace_path.?), why });
                return error.ProfileWriteFailed;
            };
            self.trace_fd = null;
            local_fs.closeChecked(fd) catch |err| {
                local_fs.removeFile(self.tmpPath());
                return err;
            };
            local_fs.rename(self.tmpPath(), self.trace_path.?) catch |err| {
                local_fs.removeFile(self.tmpPath());
                diagnosticPrint("zpq query: cannot write profile {s}: {s}\n", .{ zpq.core.remote_url.stripQuery(self.trace_path.?), @errorName(err) });
                return error.ProfileWriteFailed;
            };
        }
        if (self.summary) |fmt| {
            var aw: std.Io.Writer.Allocating = .init(gpa);
            defer aw.deinit();
            const summary = try zpq.profile_summary.compute(gpa, p);
            switch (fmt) {
                .text => try zpq.profile_summary.writeText(summary, p, &aw.writer),
                .json => {
                    try zpq.profile_summary.writeJson(summary, p, &aw.writer);
                    try aw.writer.writeByte('\n');
                },
            }
            var w: StdoutWriter = .{ .fd = std.Io.File.stderr().handle };
            defer w.flush() catch {};
            if (machine_diagnostics and fmt == .json) {
                try w.writeAll("{\"type\":\"profile\",");
                try w.writeAll(aw.written()[1..]);
            } else try w.writeAll(aw.written());
            try w.flush();
        }
    }
};

/// The command line as typed, arguments with spaces or quotes single-quoted, for the profile's metadata.
fn commandLine(arena: std.mem.Allocator, args: std.process.Args) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var it = if (@import("builtin").os.tag == .windows) try std.process.Args.Iterator.initAllocator(args, arena) else std.process.Args.Iterator.init(args);
    defer if (@import("builtin").os.tag == .windows) it.deinit();
    var first = true;
    while (it.next()) |a| {
        if (!first) try out.append(arena, ' ');
        first = false;
        const plain = a.len > 0 and std.mem.indexOfAny(u8, a, " \t'\"*$\\") == null;
        if (plain) {
            try out.appendSlice(arena, a);
            continue;
        }
        try out.append(arena, '\'');
        for (a) |c| if (c == '\'') try out.appendSlice(arena, "'\\''") else try out.append(arena, c);
        try out.append(arena, '\'');
    }
    return out.items;
}

fn splitCsv(arena: std.mem.Allocator, csv: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var iter = std.mem.splitScalar(u8, csv, ',');
    while (iter.next()) |s| {
        const trimmed = std.mem.trim(u8, s, " \t");
        if (trimmed.len > 0) try out.append(arena, trimmed);
    }
    return out.items;
}

/// Expand a path that may contain `*` against the local filesystem.
/// `data/*.parquet` → all matching files in `data/`, sorted.
const expandGlob = zpq.frontend.expandGlob;

/// Open a parquet file via zpq and emit a JSON report describing what
/// we saw — schema leaves, row count, and a per-column-chunk decode
/// status (ok/error). Output goes to stdout. Caller (Python harness)
/// compares against pyarrow.
fn runConform(gpa: std.mem.Allocator, path: []const u8) !bool {
    const display_path = zpq.core.remote_url.stripQuery(path);
    const file_bytes = readFile(gpa, path) catch |err| {
        diagnosticPrint("zpq conform: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessage(err) });
        try jsonFatal(gpa, "open_failed", err);
        return false;
    };
    defer gpa.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const meta = metadata.open(arena, file_bytes) catch |err| {
        diagnosticPrint("zpq conform: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessage(err) });
        try jsonFatal(gpa, "metadata_open_failed", err);
        return false;
    };

    var w: StdoutWriter = .{};
    defer w.flush() catch {};

    try w.writeAll("{\"path\":\"");
    try writeJsonString(&w, display_path);
    try w.print("\",\"num_rows\":{d},\"num_row_groups\":{d},\"num_schema_elems\":{d},\"created_by\":\"", .{ meta.num_rows, meta.row_groups.items.len, meta.schema.items.len });
    if (meta.created_by) |cb| try writeJsonString(&w, cb);

    // Build the schema tree — gives nested-aware leaf info. If this
    // fails, the file's schema is something we can't represent.
    const tree_result = schema_tree.SchemaTree.build(arena, meta.schema.items);
    if (tree_result) |tree| {
        try w.print("\",\"tree_leaves\":{d},\"leaves\":[", .{tree.leaves.len});
        var first_leaf = true;
        for (tree.leaves) |leaf| {
            if (!first_leaf) try w.writeAll(",");
            first_leaf = false;
            try w.writeAll("{\"name\":\"");
            try writeJsonString(&w, leaf.name);
            try w.writeAll("\",\"path\":\"");
            // Joined path for easy comparison with pyarrow / hardwood.
            for (leaf.path, 0..) |seg, i| {
                if (i > 0) try w.writeAll(".");
                try writeJsonString(&w, seg);
            }
            try w.writeAll("\",\"type\":\"");
            try w.writeAll(@tagName(leaf.type));
            try w.print("\",\"max_def\":{d},\"max_rep\":{d},\"column_index\":{d}}}", .{ leaf.max_def, leaf.max_rep, leaf.column_index });
        }
    } else |err| {
        try w.print("\",\"tree_build_failed\":\"{s}\",\"leaves\":[", .{@errorName(err)});
    }
    try w.writeAll("],\"decode\":[");

    // Try to decode every flat leaf in the first row group.
    var first_dec = true;
    if (meta.row_groups.items.len > 0) {
        const rg0 = &meta.row_groups.items[0];
        for (rg0.columns.items, 0..) |chunk, ci| {
            if (!first_dec) try w.writeAll(",");
            first_dec = false;
            try w.writeAll("{\"col_idx\":");
            try w.print("{d}", .{ci});
            try w.writeAll(",\"name\":\"");
            const cm = chunk.meta_data orelse {
                try w.writeAll("?\",\"status\":\"missing_meta\"}");
                continue;
            };
            const col_name = if (cm.path_in_schema.items.len > 0) cm.path_in_schema.items[0] else "?";
            try writeJsonString(&w, col_name);
            try w.writeAll("\",\"type\":\"");
            try w.writeAll(@tagName(cm.type));
            try w.writeAll("\",\"codec\":\"");
            try w.writeAll(@tagName(cm.codec));
            try w.writeAll("\",\"num_values\":");
            try w.print("{d}", .{cm.num_values});
            try w.writeAll(",\"status\":\"");

            const status = tryDecodeColumn(arena, file_bytes, &meta, rg0, chunk);
            try writeJsonString(&w, status);
            try w.writeAll("\"}");
        }
    }
    try w.writeAll("]}\n");
    try w.flush();
    return true;
}

fn tryDecodeColumn(
    arena: std.mem.Allocator,
    file_bytes: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    chunk: schema.ColumnChunk,
) []const u8 {
    _ = rg;
    const cm = chunk.meta_data orelse return "missing_meta";
    const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    if (start + len > file_bytes.len) return "out_of_range";
    const chunk_bytes = file_bytes[start .. start + len];

    // Use the full path_in_schema (multi-element for nested columns)
    // so storedLevels walks the tree and computes max_def/max_rep
    // correctly, instead of treating every column as flat.
    const levels = meta.storedLevels(cm.path_in_schema.items);
    const num_rows: usize = @intCast(cm.num_values);

    // FIXED_LEN_BYTE_ARRAY needs its fixed width so the reader uses the
    // fixed-len (not length-prefixed) decoder. 0 for everything else.
    const flba_tl: usize = if (cm.type == .FIXED_LEN_BYTE_ARRAY) blk: {
        const se = meta.storedSchema(cm.path_in_schema.items);
        break :blk if (se) |s| (if (s.element.type_length) |t| @intCast(t) else 0) else 0;
    } else 0;

    return switch (cm.type) {
        .INT32 => decodeOne(i32, arena, chunk_bytes, cm.codec, levels, num_rows, 0),
        .INT64 => decodeOne(i64, arena, chunk_bytes, cm.codec, levels, num_rows, 0),
        .FLOAT => decodeOne(f32, arena, chunk_bytes, cm.codec, levels, num_rows, 0),
        .DOUBLE => decodeOne(f64, arena, chunk_bytes, cm.codec, levels, num_rows, 0),
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => decodeOne([]const u8, arena, chunk_bytes, cm.codec, levels, num_rows, flba_tl),
        .BOOLEAN => decodeOne(bool, arena, chunk_bytes, cm.codec, levels, num_rows, 0),
        .INT96 => "skip_int96",
    };
}

fn decodeOne(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk_bytes: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_rows: usize,
    type_length: usize,
) []const u8 {
    var rdr = column.ColumnChunkReader(T).init(chunk_bytes, codec, levels, arena);
    rdr.type_length = type_length;
    _ = rdr.readAll(num_rows) catch |e| return switch (e) {
        error.OutOfMemory => "alloc_failed",
        error.ShortDecode => "short_decode",
        else => @errorName(e),
    };
    return "ok";
}

fn jsonFatal(gpa: std.mem.Allocator, kind: []const u8, err: anyerror) !void {
    var w: StdoutWriter = .{};
    defer w.flush() catch {};
    _ = gpa;
    try w.writeAll("{\"error\":\"");
    try writeJsonString(&w, kind);
    try w.writeAll("\",\"reason\":\"");
    try writeJsonString(&w, @errorName(err));
    try w.writeAll("\",\"message\":\"");
    try writeJsonString(&w, zpq.frontend.failureMessage(err));
    try w.writeAll("\"}\n");
    try w.flush();
}

fn writeJsonString(w: *StdoutWriter, s: []const u8) !void {
    try engine.writeJsonString(w, s);
}

const StdoutWriter = struct {
    fd: if (@import("builtin").os.tag == .windows) ?local_fs.fd_t else local_fs.fd_t = if (@import("builtin").os.tag == .windows) null else 1,
    inner: ?engine.StdoutWriter = null,

    fn getInner(self: *StdoutWriter) *engine.StdoutWriter {
        if (self.inner == null) {
            self.inner = .{ .fd = self.fd };
        }
        return &self.inner.?;
    }

    pub fn writeAll(self: *StdoutWriter, bytes: []const u8) !void {
        try self.getInner().writeAll(bytes);
    }

    pub fn print(self: *StdoutWriter, comptime fmt: []const u8, args: anytype) !void {
        try self.getInner().print(fmt, args);
    }

    pub fn writeByte(self: *StdoutWriter, c: u8) !void {
        try self.getInner().writeByte(c);
    }

    pub fn flush(self: *StdoutWriter) !void {
        if (self.inner) |*in| try in.flush();
    }
};

fn readFile(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return local_fs.readFile(allocator, path) catch |err| switch (err) {
        error.OutOfMemory, error.ShortRead => err,
        error.NameTooLong => error.PathTooLong,
        else => error.OpenFailed,
    };
}

fn printLogicalType(ws: *StdoutWriter, lt: schema.LogicalType) !void {
    switch (lt) {
        .STRING => try ws.writeAll("STRING"),
        .MAP => try ws.writeAll("MAP"),
        .LIST => try ws.writeAll("LIST"),
        .ENUM => try ws.writeAll("ENUM"),
        .DECIMAL => |d| try ws.print("DECIMAL({d},{d})", .{ d.precision, d.scale }),
        .DATE => try ws.writeAll("DATE"),
        .TIME => |t| try ws.print("TIME({s},isAdjustedToUTC={})", .{ @tagName(t.unit), t.isAdjustedToUTC }),
        .TIMESTAMP => |ts| try ws.print("TIMESTAMP({s},isAdjustedToUTC={})", .{ @tagName(ts.unit), ts.isAdjustedToUTC }),
        .INTEGER => |i| try ws.print("INTEGER({d},{s})", .{ i.bitWidth, if (i.isSigned) "signed" else "unsigned" }),
        .UNKNOWN => try ws.writeAll("UNKNOWN"),
        .JSON => try ws.writeAll("JSON"),
        .BSON => try ws.writeAll("BSON"),
        .UUID => try ws.writeAll("UUID"),
        .FLOAT16 => try ws.writeAll("FLOAT16"),
    }
}

fn printLogicalOrConverted(ws: *StdoutWriter, leaf: schema_tree.PrimitiveNode) !void {
    if (leaf.logical_type) |lt| {
        try ws.writeAll(" [Logical: ");
        try printLogicalType(ws, lt);
        try ws.writeAll("]");
    } else if (leaf.converted_type) |ct| {
        try ws.writeAll(" [Logical: ");
        switch (ct) {
            .UTF8 => try ws.writeAll("STRING"),
            .MAP => try ws.writeAll("MAP"),
            .MAP_KEY_VALUE => try ws.writeAll("MAP"),
            .LIST => try ws.writeAll("LIST"),
            .ENUM => try ws.writeAll("ENUM"),
            .DECIMAL => {
                const p = leaf.precision orelse 0;
                const s = leaf.scale orelse 0;
                try ws.print("DECIMAL({d},{d})", .{ p, s });
            },
            .DATE => try ws.writeAll("DATE"),
            .TIME_MILLIS => try ws.writeAll("TIME(MILLIS,isAdjustedToUTC=true)"),
            .TIME_MICROS => try ws.writeAll("TIME(MICROS,isAdjustedToUTC=true)"),
            .TIMESTAMP_MILLIS => try ws.writeAll("TIMESTAMP(MILLIS,isAdjustedToUTC=true)"),
            .TIMESTAMP_MICROS => try ws.writeAll("TIMESTAMP(MICROS,isAdjustedToUTC=true)"),
            .UINT_8 => try ws.writeAll("INTEGER(8,unsigned)"),
            .UINT_16 => try ws.writeAll("INTEGER(16,unsigned)"),
            .UINT_32 => try ws.writeAll("INTEGER(32,unsigned)"),
            .UINT_64 => try ws.writeAll("INTEGER(64,unsigned)"),
            .INT_8 => try ws.writeAll("INTEGER(8,signed)"),
            .INT_16 => try ws.writeAll("INTEGER(16,signed)"),
            .INT_32 => try ws.writeAll("INTEGER(32,signed)"),
            .INT_64 => try ws.writeAll("INTEGER(64,signed)"),
            .JSON => try ws.writeAll("JSON"),
            .BSON => try ws.writeAll("BSON"),
            .INTERVAL => try ws.writeAll("INTERVAL"),
        }
        try ws.writeAll("]");
    }
}

fn runSchema(init: std.process.Init, path: []const u8) !void {
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    runSchemaChecked(gpa, init.io, init.minimal.environ, path) catch |err| switch (err) {
        error.SchemaFailed => exitWith(1),
        else => return err,
    };
}

fn runSchemaChecked(gpa: std.mem.Allocator, io: std.Io, env: std.process.Environ, path: []const u8) !void {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Of a local file only the pages around the footer are touched, however large it is.
    var mapped: ?local_fs.Mapped = null;
    defer if (mapped) |m| m.unmap();

    const display_path = zpq.core.remote_url.stripQuery(path);
    var meta: schema.FileMetaData = undefined;
    if (zpq.core.remote_url.isRemoteUrl(path)) {
        meta = engine.fetchS3Schema(.{
            .gpa = gpa,
            .env = env,
            .io = io,
        }, path, arena) catch |err| {
            diagnosticPrint("zpq schema: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessageFor(display_path, err) });
            return error.SchemaFailed;
        };
    } else {
        mapped = local_fs.mapFile(path) catch |err| {
            // An empty file can't be mapped, and is too short like any other without a footer.
            const why = if (err == error.EmptyFile) error.TooSmall else err;
            diagnosticPrint("zpq schema: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessageFor(display_path, why) });
            return error.SchemaFailed;
        };

        meta = metadata.open(arena, mapped.?.bytes) catch |err| {
            diagnosticPrint("zpq schema: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessageFor(display_path, err) });
            return error.SchemaFailed;
        };
    }

    var ws: StdoutWriter = .{};
    defer ws.flush() catch {};

    var codec_name: []const u8 = "UNCOMPRESSED";
    if (meta.row_groups.items.len > 0 and meta.row_groups.items[0].columns.items.len > 0) {
        if (meta.row_groups.items[0].columns.items[0].meta_data) |cm| {
            codec_name = @tagName(cm.codec);
        }
    }

    try ws.print("rows: {d}, row_groups: {d}, codec: {s}\n", .{ meta.num_rows, meta.row_groups.items.len, codec_name });

    const tree = schema_tree.SchemaTree.build(arena, meta.schema.items) catch |err| {
        diagnosticPrint("zpq schema: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessageFor(display_path, err) });
        return error.SchemaFailed;
    };

    for (tree.leaves) |leaf| {
        for (leaf.path, 0..) |seg, i| {
            if (i > 0) try ws.writeAll(".");
            try ws.writeAll(seg);
        }
        try ws.print(": {s} ({s})", .{ @tagName(leaf.type), @tagName(leaf.repetition) });
        try printLogicalOrConverted(&ws, leaf);
        try ws.writeAll("\n");
    }
    try ws.flush();
}

fn runInspect(init: std.process.Init, iter: *std.process.Args.Iterator) !void {
    var arena_state = std.heap.ArenaAllocator.init(zpq.core.memory.processAllocator(init.gpa));
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var paths: std.ArrayList([]const u8) = .empty;
    var json = false;
    var detail = false;
    while (iter.next()) |arg| {
        if (std.mem.eql(u8, arg, "--format")) {
            if (!std.mem.eql(u8, iter.next() orelse "", "json")) {
                diagnosticPrint("zpq inspect: --format requires json; omit it for text\n", .{});
                return error.BadArgs;
            }
            json = true;
        } else if (help.asked(arg)) {
            return printHelp(.inspect);
        } else if (std.mem.eql(u8, arg, "--detail")) {
            detail = true;
        } else if (std.mem.startsWith(u8, arg, "-")) {
            diagnosticPrint("zpq inspect: unrecognized option: {s}; see `zpq inspect --help`\n", .{arg});
            return error.BadArgs;
        } else {
            const expanded = try expandGlob(arena, init.io, arg, init.minimal.environ, null);
            if (expanded.len == 0) {
                diagnosticPrint("zpq inspect: no matches for {s}; check the basename wildcard\n", .{zpq.core.remote_url.stripQuery(arg)});
                return error.BadArgs;
            }
            try paths.appendSlice(arena, expanded);
        }
    }
    if (paths.items.len == 0) return error.NoInputs;
    var ws: StdoutWriter = .{};
    if (json) try ws.writeAll("{\"schema_version\":1,\"files\":[");
    var failures: usize = 0;
    for (paths.items, 0..) |path, i| {
        if (json and i != 0) try ws.writeByte(',');
        var file_arena = std.heap.ArenaAllocator.init(zpq.core.memory.processAllocator(init.gpa));
        defer file_arena.deinit();
        const display_path = zpq.core.remote_url.stripQuery(path);
        const report = @import("inspect.zig").inspect(file_arena.allocator(), init.minimal.environ, path, detail) catch |err| {
            failures += 1;
            diagnosticPrint("zpq inspect: {s}: {s}\n", .{ display_path, zpq.frontend.failureMessageFor(display_path, err) });
            if (json) {
                try ws.writeAll(try std.json.Stringify.valueAlloc(file_arena.allocator(), .{
                    .path = display_path,
                    .status = "error",
                    .cause = @errorName(err),
                    .message = zpq.frontend.failureMessageFor(display_path, err),
                }, .{}));
            }
            continue;
        };
        if (json) {
            try ws.writeAll(try std.json.Stringify.valueAlloc(file_arena.allocator(), report, .{}));
        } else {
            try ws.print("{s}: Parquet v{d}, {d} rows, {d} bytes, {d} row groups\n", .{
                display_path, report.parquet_version, report.rows, report.bytes, report.row_groups.len,
            });
            try ws.print("  created_by: {s}; sorting_columns: unsupported\n", .{report.created_by orelse "unknown"});
            for (report.row_groups) |group| {
                try ws.print("  row group {d}: {d} rows, {d} uncompressed bytes\n", .{
                    group.ordinal, group.rows, group.uncompressed_bytes,
                });
                for (group.columns) |col| {
                    try ws.writeAll("    ");
                    for (col.path, 0..) |part, pi| {
                        if (pi != 0) try ws.writeByte('.');
                        try ws.writeAll(part);
                    }
                    try ws.print(" {s} {s}: {d}/{d} compressed/uncompressed bytes\n", .{
                        col.physical_type, col.codec, col.compressed_bytes, col.uncompressed_bytes,
                    });
                    try ws.print("      min={s} ({s}) max={s} ({s}); nulls=", .{
                        col.min.value orelse col.min.state, col.min.exactness,
                        col.max.value orelse col.max.state, col.max.exactness,
                    });
                    if (col.null_count) |n| try ws.print("{d}", .{n}) else try ws.writeAll("unknown");
                    if (std.mem.eql(u8, col.physical_type, "FLOAT") or std.mem.eql(u8, col.physical_type, "DOUBLE")) {
                        if (col.nan_count) |n| try ws.print(", NaNs={d}", .{n}) else try ws.writeAll(", NaNs=unknown");
                    }
                    try ws.writeByte('\n');
                    try ws.print("      index={s}/{s}, Bloom={s}, dictionary fallback={s}\n", .{
                        col.column_index.state, col.offset_index.state, col.bloom_filter.state, col.dictionary_fallback,
                    });
                    for (col.hints) |hint| try ws.print("      hint: {s}\n", .{hint});
                }
            }
            try ws.writeAll("  Use --format json for full types/offsets/encodings; --detail is bounded.\n");
        }
    }
    if (json) try ws.writeAll("]}\n");
    try ws.flush();
    if (failures != 0) return error.InspectionFailed;
}

test "what can't be asked for together is refused before an engine is chosen" {
    const gpa = std.testing.allocator;
    const sql: QueryOptions = .{ .query = "SELECT 1" };
    var flags: QueryOptions = .{};
    defer flags.deinit(gpa);
    try std.testing.expectError(error.BadArgs, flags.checkTogether());
    try flags.inputs_raw.append(gpa, "a.parquet");
    var bloom = sql;
    defer bloom.bloom_filters.deinit(gpa);
    try bloom.bloom_filters.append(gpa, try engine.BloomSpec.parse("k"));

    const Case = struct { base: QueryOptions, set: []const []const u8, fails: ?anyerror = null };
    for ([_]Case{
        .{ .base = sql, .set = &.{} },
        .{ .base = sql, .set = &.{ "output=out.answer", "format=csv" } },
        .{ .base = sql, .set = &.{"output=s3://b/k.parquet"} },
        .{ .base = sql, .set = &.{"filter"}, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{"select"}, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{"columns_csv"}, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{"aggregate"}, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{"group_by"}, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{"column_order"}, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{"query=SELECT 1"}, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{ "filter", "columns_csv" } },
        .{ .base = flags, .set = &.{ "select", "columns_csv" }, .fails = error.AggregateMutexWithSelect },
        .{ .base = flags, .set = &.{ "aggregate", "select" }, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{ "aggregate", "columns_csv" }, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{ "group_by", "select" }, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{ "group_by", "columns_csv" }, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{"column_order"}, .fails = error.BadArgs },
        .{ .base = flags, .set = &.{ "column_order", "group_by", "aggregate" } },
        .{ .base = bloom, .set = &.{}, .fails = error.BadArgs },
        .{ .base = bloom, .set = &.{"output=out.parquet"} },
        .{ .base = sql, .set = &.{ "output=az://c/k.csv", "format=csv" }, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{ "output=s3://b/k.json", "format=json" }, .fails = error.BadArgs },
        .{ .base = sql, .set = &.{ "output=abfs://c@a/k", "format=jsonl" }, .fails = error.BadArgs },
    }) |case| {
        var o = case.base;
        for (case.set) |set| {
            const name, const value = std.mem.cutScalar(u8, set, '=') orelse .{ set, "x" };
            inline for (.{ "query", "output", "filter", "select", "columns_csv", "aggregate", "group_by", "column_order" }) |field| {
                if (std.mem.eql(u8, name, field)) @field(o, field) = value;
            }
            if (std.mem.eql(u8, name, "format")) o.format = std.meta.stringToEnum(CliFormat, value).?;
        }
        if (case.fails) |err| try std.testing.expectError(err, o.checkTogether()) else try o.checkTogether();
    }
}

test "each option that is a gap is told as that one and no other" {
    const gpa = std.testing.allocator;
    const Gaps = zpq.route.Gaps;
    // None of these is one. That a file's name ends in .csv says nothing: only --format does.
    {
        var o: QueryOptions = .{
            .query = "SELECT 1",
            .fsync = false,
            .parallelism = 4,
            .max_memory = 1 << 20,
            .max_expression_depth = 500,
            .explain = true,
            .summary = true,
            .scan_all = true,
            .trust_stats = true,
            .unordered = true,
            .cache = true,
            .fast_levels = true,
            .limit = 10,
            .input_format = .csv,
            .codec = .ZSTD,
            .profile_out = .{ .trace_path = "trace.json", .summary = .json },
        };
        defer o.deinit(gpa);
        try o.csv_nulls.append(gpa, "NA");
        for ([_]?[]const u8{ null, "-", "out.parquet", "out.csv", "out.answer" }) |output| {
            for ([_]?CliFormat{ null, .jsonl, .json, .csv, .parquet }) |format| {
                o.output = output;
                o.format = format;
                const want: Gaps = if (o.outputFormat() == .parquet) .initOne(.parquet_output) else .empty;
                try std.testing.expectEqual(want, o.gaps());
            }
        }
    }
    for (std.enums.values(zpq.route.Gap)) |gap| {
        var o: QueryOptions = .{ .output = "out.parquet" };
        defer o.deinit(gpa);
        try o.inputs_raw.append(gpa, "in.parquet");
        try std.testing.expectEqual(Gaps.initOne(.parquet_output), o.gaps());
        switch (gap) {
            .parquet_output => continue, // as it stands
            .stage_timestamps => o.stage_timestamps = true,
        }
        try o.checkTogether();
        var want: Gaps = .initOne(gap);
        want.setPresent(.parquet_output, o.outputFormat() == .parquet);
        try std.testing.expectEqual(want, o.gaps());
    }
    for ([_][]const u8{ "s3://b/k.parquet", "az://c/k.parquet", "abfs://c@a/k.parquet" }) |output| {
        const o: QueryOptions = .{ .output = output };
        try std.testing.expectEqual(Gaps.initOne(.parquet_output), o.gaps());
    }
}

test "what an engine refuses or can't do exits with 2 before a query runs, and with 1 once it does" {
    for ([_]anyerror{
        error.UnsupportedQuery,     error.UnsupportedFormat,            error.UnsupportedColumn,
        error.UnsupportedStep,      error.InputOutputSame,              error.OutputNotRegular,
        error.JoinKeyType,          error.JoinKeyTypeMismatch,          error.UnsupportedJoin,
        error.UnsupportedAggregate, error.SetOperationColumns,          error.SetOperationTypes,
        error.WindowDefaultType,    error.WindowTimestampDefault,       error.BadS3Url,
        error.CsvRemoteInput,       error.ArrowLogicalTypeNotSupported,
    }) |err| {
        try std.testing.expectEqual(@as(u8, 2), queryExitCode(err, false));
        try std.testing.expectEqual(@as(u8, 1), queryExitCode(err, true));
    }
}

test "CLI summary JSON and SQL diagnostics strip inline SAS query" {
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    const marker = "SAS_MARKER_DO_NOT_PRINT";
    const sas = "sv=2023-11-03&spr=https,http&sig=" ++ marker;
    const sas_url = "https://exampleaccount.blob.core.windows.net/ctr/out.parquet?" ++ sas;
    const clean_url = "https://exampleaccount.blob.core.windows.net/ctr/out.parquet";
    try writeSummaryTo(&aw.writer, sas_url, 10, .{}, 1000);
    const json = aw.written();
    try std.testing.expect(std.mem.indexOf(u8, json, "\"output\":\"" ++ clean_url ++ "\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, marker) == null);
    // The line stays one object, with the engine's name in it wherever `ZPQ_ENGINE` can choose.
    const line = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer line.deinit();
    const engine_name = line.value.object.get("engine");
    if (build_options.engine_switch) try std.testing.expectEqualStrings("today", engine_name.?.string) else try std.testing.expect(engine_name == null);
    try std.testing.expectEqual(@as(u8, 2), queryExitCode(error.DamagedAzureSas, false));

    // All five damaged az:// SAS forms are stripped in --summary=json and quoted SQL diagnostics
    // (each output asserts the clean prefix IS present, so turning off hiding would leak `marker` and fail).
    const az_clean = "az://ctr/f.parquet";
    const damaged_az_urls = [_][]const u8{
        az_clean ++ "?sv=2023-11-03&sig=ab/cd=" ++ marker,
        az_clean ++ "?sv=2023-11-03&sig=" ++ marker ++ "&",
        az_clean ++ "?sv=2023-11-03&&sig=" ++ marker,
        az_clean ++ "?sv=2023-11-03&sp=&sig=" ++ marker,
        az_clean ++ "?sig=" ++ marker,
    };
    for (damaged_az_urls) |bad_az| {
        var sum_aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer sum_aw.deinit();
        try writeSummaryTo(&sum_aw.writer, bad_az, 10, .{}, 1000);
        try std.testing.expect(std.mem.indexOf(u8, sum_aw.written(), "\"output\":\"" ++ az_clean ++ "\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, sum_aw.written(), marker) == null);
    }

    // SQL syntax errors quoting a signed address and unknown-column diagnostics through the CLI's capture hook.
    if (comptime @hasDecl(zpq.core.expr.sql_parser, "parseSqlQuery")) {
        var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();

        const saved_parser = zpq.core.expr.sql_parser.diagnostic_fn;
        const saved_frontend = zpq.frontend.diagnostic_fn;
        const saved_machine = machine_diagnostics;
        zpq.core.expr.sql_parser.diagnostic_fn = captureSqlDiagnostic;
        zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
        machine_diagnostics = true;
        defer {
            zpq.core.expr.sql_parser.diagnostic_fn = saved_parser;
            zpq.frontend.diagnostic_fn = saved_frontend;
            machine_diagnostics = saved_machine;
            diagnostic_len = 0;
        }

        const sql_syntax_cases = [_][]const u8{
            try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE", .{sas_url}),
            try std.fmt.allocPrint(a, "SELECT * '{s}'", .{sas_url}),
        };
        for (sql_syntax_cases) |sql_text| {
            diagnostic_len = 0;
            const err = if (zpq.core.expr.sql_parser.parseSqlQuery(a, sql_text)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            var diag: Diag = .{};
            zpq.frontend.queryError(err, &diag);
            const captured = diagnostic_buffer[0..diagnostic_len];
            try std.testing.expect(captured.len > 0);
            try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
        }
        for (damaged_az_urls) |bad_az| {
            diagnostic_len = 0;
            const sql_text = try std.fmt.allocPrint(a, "SELECT * '{s}'", .{bad_az});
            const err = if (zpq.core.expr.sql_parser.parseSqlQuery(a, sql_text)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            var diag: Diag = .{};
            zpq.frontend.queryError(err, &diag);
            const captured = diagnostic_buffer[0..diagnostic_len];
            try std.testing.expect(std.mem.indexOf(u8, captured, az_clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
        }

        // Exact lead repro cases: blob names with parens, commas, spaces, and spaces inside the signature,
        // in SQL syntax diagnostics quoting the query (`SELECT id FROM 'f' WHERE id = 1 '<addr>'`).
        const punct_cases = [_]struct { addr: []const u8, clean: []const u8 }{
            .{
                .addr = "https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=1&sig=" ++ marker,
                .clean = "https://exampleaccount.blob.core.windows.net/c/a.parquet",
            },
            .{
                .addr = "https://exampleaccount.blob.core.windows.net/c/a(1).parquet?sv=1&sig=" ++ marker,
                .clean = "https://exampleaccount.blob.core.windows.net/c/a(1).parquet",
            },
            .{
                .addr = "https://exampleaccount.blob.core.windows.net/c/a,b.parquet?sv=1&sig=" ++ marker,
                .clean = "https://exampleaccount.blob.core.windows.net/c/a,b.parquet",
            },
            .{
                .addr = "az://c/my dir/a.parquet?sv=1&sig=" ++ marker,
                .clean = "az://c/my dir/a.parquet",
            },
        };
        for (punct_cases) |pc| {
            diagnostic_len = 0;
            const sql_text = try std.fmt.allocPrint(a, "SELECT id FROM 'f' WHERE id = 1 '{s}'", .{pc.addr});
            const err = if (zpq.core.expr.sql_parser.parseSqlQuery(a, sql_text)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            var diag: Diag = .{};
            zpq.frontend.queryError(err, &diag);
            const captured = diagnostic_buffer[0..diagnostic_len];
            try std.testing.expect(std.mem.indexOf(u8, captured, pc.clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
        }

        // Queries that name the signed address and fail once the blob is open.
        if (comptime !zpq.test_skip.lacks(.posix)) {
            const schema_mod = zpq.core.schema;
            const thrift = zpq.core.thrift;
            const encoder = zpq.core.writer.encoder;
            const id_elem: schema_mod.SchemaElement = .{
                .type = .INT64,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = "id",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
            var root = id_elem;
            root.type = null;
            root.repetition_type = null;
            root.name = "root";
            root.num_children = 1;
            var meta: schema_mod.FileMetaData = .{ .version = 1, .schema = .empty, .num_rows = 2, .row_groups = .empty, .created_by = null };
            try meta.schema.append(a, root);
            try meta.schema.append(a, id_elem);
            var pq: std.ArrayList(u8) = .empty;
            try pq.appendSlice(a, "PAR1");
            const ids = [_]i64{ 1, 2 };
            const enc = try encoder.encodeColumn(a, .{
                .values = .{ .i64 = .{ .values = &ids } },
                .schema_elem = &id_elem,
                .path_in_schema = &.{"id"},
                .codec = .UNCOMPRESSED,
            });
            var rg: schema_mod.RowGroup = .{ .columns = .empty, .total_byte_size = enc.meta.total_uncompressed_size, .num_rows = 2 };
            var cm = enc.meta;
            cm.path_in_schema = .empty;
            try cm.path_in_schema.append(a, "id");
            cm.data_page_offset += 4;
            try pq.appendSlice(a, enc.bytes);
            try rg.columns.append(a, .{ .file_path = null, .file_offset = cm.data_page_offset, .meta_data = cm });
            try meta.row_groups.append(a, rg);
            var footer: thrift.Writer = .init(a);
            try meta.write(&footer);
            try pq.appendSlice(a, footer.bytes());
            var len_buf: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_buf, @intCast(footer.bytes().len), .little);
            try pq.appendSlice(a, &len_buf);
            try pq.appendSlice(a, "PAR1");

            var fake: zpq.io.fake_azure.FakeAzure = undefined;
            try fake.start(std.testing.allocator);
            defer fake.deinit();
            fake.expected_sas = sas;
            try fake.putBlob("ctr", "out.parquet", pq.items, null);

            const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
            const env_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
            const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };

            const damaged = try a.dupe(u8, pq.items);
            @memset(damaged[4..12], 0xff);
            try fake.putBlob("ctr", "damaged.parquet", damaged, null);

            // The message for an unknown column names no input today; the one for a damaged page does.
            const directory = "https://exampleaccount.blob.core.windows.net/ctr/";
            const failures = [_]struct { column: []const u8, input: []const u8, says: []const u8 }{
                .{ .column = "no_such_col", .input = sas_url, .says = "unknown column" },
                .{
                    .column = "id",
                    .input = directory ++ "damaged.parquet?" ++ sas,
                    .says = "cannot decode input file " ++ directory ++ "damaged.parquet\n",
                },
            };
            for (failures) |failure| {
                diagnostic_len = 0;
                const sql_text = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'", .{ failure.column, failure.input });
                const parsed = try zpq.core.expr.sql_parser.parseSqlQuery(a, sql_text);
                var diag: Diag = .{};
                const ctx: engine.Context = .{ .gpa = std.testing.allocator, .env = env, .io = std.testing.io };
                const err = if (engine.runPrintTo(ctx, .{
                    .inputs = &.{failure.input},
                    .select = parsed.select_str,
                    .select_cols = parsed.select_cols,
                    .diag = &diag,
                }, .jsonl, null, -1, 0)) |_| return error.TestUnexpectedResult else |e| e;
                zpq.frontend.queryError(err, &diag);
                const captured = diagnostic_buffer[0..diagnostic_len];
                try std.testing.expect(std.mem.indexOf(u8, captured, failure.says) != null);
                try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
            }
        }
    }
}

test "every error that the planner or a parser raises exits with 2, or is known not to be about the query" {
    // A new name fails here until somebody has said which of the two it is.
    const others = [_][]const u8{
        // About a file, the memory or the place where something is, not about the query.
        "BadMagic",             "NotParquet",                 "TooSmall",            "SchemaMismatch",       "InvalidDecimalType",
        "OpenFailed",           "AlignedJoinSnapshotChanged", "UnsupportedEncoding", "IntegerNotBigint",     "IntegerNotDouble",
        "ExceededMemoryBudget", "OutOfMemory",                "Canceled",            "Overflow",

        // A value, also one that is computed before the query starts because it is constant.
                    "DateOutOfRange",
        "DecimalOverflow",      "Unsigned64OutOfRange",       "SubqueryRows",
        // Checks of the engine's own work, and what its callers turn into another error.
               "ColumnNotRead",        "MissingScalarProducer",
        "ScalarNotReady",       "UnsupportedPlan",            "TooMany",             "LimitConflict",        "NullConstant",
        "UnexpectedToken",      "Unnameable",
        // Only fan-out ends with these, and its command exits with 1 for every error.
                        "CannotSplit",         "NotPrepared",          "UnknownOrderColumn",
        "UnexpectedProduct",    "UnexpectedFileRead",         "BadMetadata",
        // Joins of requests in JSON, which the Lambda and fan-out have. No option of the CLI asks for one.
                "JoinKeyNotFound",      "JoinNotInComposite",
        "AlignedJoinKeyType",   "AlignedJoinUnordered",       "AlignedJoinNoKeys",   "InexactSourceVersion",
        // Only a program that fills in the library's own types can cause these.
        "InvalidPlan",
        "InvalidBoundPlan",
    };
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var paths: std.ArrayList([]const u8) = .empty;
    try paths.appendSlice(arena.allocator(), &.{
        "src/spine/choose.zig",         "src/spine/query.zig",         "src/frontend.zig",
        "src/core/expr/parser.zig",     "src/core/expr/syntax.zig",    "src/core/expr/parse_admit.zig",
        "src/core/expr/sql_parser.zig", "src/core/expr/sql_lower.zig", "src/core/expr/sql_names.zig",
        "src/core/filter/parser.zig",
    });
    // The sources lie beside the tests wherever these are built. A machine that only runs them has none.
    for ([_][]const u8{ "src/spine/meaning", "src/frontend" }) |folder| {
        var dir = std.Io.Dir.cwd().openDir(io, folder, .{ .iterate = true }) catch return error.SkipZigTest;
        defer dir.close(io);
        var entries = dir.iterate();
        while (try entries.next(io)) |entry| {
            // Evaluation, which only knows values, has files of its own there.
            const is_source = std.mem.endsWith(u8, entry.name, ".zig") and !std.mem.endsWith(u8, entry.name, "tests.zig") and
                !std.mem.startsWith(u8, entry.name, "eval_");
            if (is_source) try paths.append(arena.allocator(), try std.fs.path.join(arena.allocator(), &.{ folder, entry.name }));
        }
    }
    var met: usize = 0;
    var unknown: usize = 0;
    for (paths.items) |path| {
        const text = try std.Io.Dir.cwd().readFileAlloc(io, path, arena.allocator(), .limited(16 << 20));
        var in_test = false;
        var lines = std.mem.splitScalar(u8, text, '\n');
        while (lines.next()) |line| {
            if (std.mem.startsWith(u8, line, "test \"")) in_test = true;
            defer if (std.mem.startsWith(u8, line, "}")) {
                in_test = false;
            };
            if (in_test) continue;
            const code = line[0 .. std.mem.indexOf(u8, line, "//") orelse line.len];
            for ([_][]const u8{ "return error.", "orelse error.", "else error.", "=> error.", "= error." }) |raises| {
                var from: usize = 0;
                while (std.mem.indexOfPos(u8, code, from, raises)) |at| {
                    from = at + raises.len;
                    // `== error.X` compares, it raises nothing.
                    if (raises[0] == '=' and at > 0 and (code[at - 1] == '=' or code[at - 1] == '!')) continue;
                    var end = from;
                    while (end < code.len and (std.ascii.isAlphanumeric(code[end]) or code[end] == '_')) end += 1;
                    const name = code[from..end];
                    met += 1;
                    for (refusals ++ others) |known| {
                        if (std.mem.eql(u8, known, name)) break;
                    } else {
                        unknown += 1;
                        std.debug.print("{s} raises error.{s}: put it into `refusals` (exit 2) or `others` (exit 1)\n", .{ path, name });
                    }
                }
            }
        }
    }
    try std.testing.expect(met > 400);
    try std.testing.expectEqual(0, unknown);
}

test "CLI outlet hides SAS across spine -o, window trace, percent-encoded 404, schema, and --summary=json" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX loopback fake Azure");
    const gpa = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const marker = "OUTLET_MARKER_DO_NOT_PRINT";
    const sas = "sv=2023-11-03&spr=https,http&sig=" ++ marker;

    const StderrCap = struct {
        var buf: [16 * 1024]u8 = undefined;
        var len: usize = 0;
        fn write(s: []const u8) void {
            const n = @min(s.len, buf.len - len);
            @memcpy(buf[len..][0..n], s[0..n]);
            len += n;
        }
        fn text() []const u8 {
            return buf[0..len];
        }
    };

    const saved_stderr = zpq.core.remote_url.test_stderr_sink;
    const saved_parser = if (comptime build_options.enable_sql) zpq.core.expr.sql_parser.diagnostic_fn else zpq.core.expr.parse_admit.diagnostic_fn;
    const saved_frontend = zpq.frontend.diagnostic_fn;
    const saved_machine = machine_diagnostics;
    zpq.core.remote_url.test_stderr_sink = StderrCap.write;
    defer {
        zpq.core.remote_url.test_stderr_sink = saved_stderr;
        if (comptime build_options.enable_sql)
            zpq.core.expr.sql_parser.diagnostic_fn = saved_parser
        else
            zpq.core.expr.parse_admit.diagnostic_fn = saved_parser;
        zpq.frontend.diagnostic_fn = saved_frontend;
        machine_diagnostics = saved_machine;
        diagnostic_len = 0;
    }

    // 1. `zpq query --spine -q "SELECT * FROM 'az://c/p.parquet'" -o "az://c/o.parquet?sv=...&sig=MARKER"`
    {
        var diag: Diag = .{};
        var remote_dst: zpq.spine.output_remote.Target = .{};
        defer remote_dst.deinit();
        try std.testing.expectError(
            error.DamagedAzureSas,
            remote_dst.open(gpa, std.testing.io, .empty, "az://c/o.parquet?sv=2024-11-04&sig=bad/raw=" ++ marker, .{ .diag = &diag }),
        );
        machine_diagnostics = false;
        StderrCap.len = 0;
        zpq.frontend.queryError(error.DamagedAzureSas, &diag);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/o.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);
    }

    // 2. `ZPQ_WINDOW_TRACE=1` with a window function over a signed Azure URL hides the SAS in stderr trace.
    if (comptime @hasDecl(zpq.core.expr.sql_parser, "parseSqlQuery")) {
        const DummyStager = struct {
            fn stage(_: *anyopaque, _: []const u8, _: []const u8, _: bool) anyerror!void {
                return error.StopAfterTrace;
            }
            fn finish(_: *anyopaque, _: []const u8, _: setops.Origin) anyerror!void {
                return error.StopAfterTrace;
            }
            fn say(_: []const u8) void {}
        };
        var dummy: u8 = 0;
        const win_sql: [:0]const u8 = "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM 'az://c/p.parquet?" ++ sas ++ "'";
        var refusal: zpq.core.expr.sql_windows.Refusal = .{};
        const plan = try zpq.core.expr.sql_windows.build(a, win_sql, &refusal, null);
        const env_lines = [_:null]?[*:0]const u8{"ZPQ_WINDOW_TRACE=1"};
        const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };
        machine_diagnostics = false;
        StderrCap.len = 0;
        try std.testing.expectError(
            error.StopAfterTrace,
            engine.windows.run(gpa, std.testing.io, env, plan, null, .{
                .ptr = &dummy,
                .stage = DummyStager.stage,
                .finish = DummyStager.finish,
                .say = DummyStager.say,
            }, 64 << 20),
        );
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "window input:") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/p.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);
    }

    // 3. `https://.../c/a.parquet%3Fsv=...&sig=MARKER` decoded and returning 404 hides the signature in stderr and JSON.
    {
        var fake: zpq.io.fake_azure.FakeAzure = undefined;
        try fake.start(gpa);
        defer fake.deinit();
        fake.auth_mode = .any;
        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_ANONYMOUS=1",
        };
        const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };
        const enc_url = "https://exampleaccount.blob.core.windows.net/c/a.parquet%3F" ++ sas;
        var diag: Diag = .{};
        const ctx: engine.Context = .{ .gpa = gpa, .env = env, .io = std.testing.io };
        const err = if (engine.runPrintTo(ctx, .{ .inputs = &.{enc_url}, .diag = &diag }, .jsonl, null, -1, 0)) |_|
            return error.TestUnexpectedResult
        else |e|
            e;
        machine_diagnostics = false;
        zpq.frontend.diagnostic_fn = null;
        StderrCap.len = 0;
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "a.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "404") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);

        machine_diagnostics = true;
        zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
        diagnostic_len = 0;
        zpq.frontend.queryError(err, &diag);
        var json_aw: std.Io.Writer.Allocating = .init(gpa);
        defer json_aw.deinit();
        try emitErrorTo(&json_aw.writer, err);
        try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), "a.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), marker) == null);
    }

    // 4. `zpq schema` with `AZ://`, `wasbs://`, and bare host address, plus `--summary=json` `message`.
    {
        const cases = [_]struct { path: []const u8, clean: []const u8 }{
            .{ .path = "AZ://c/a.parquet?" ++ sas, .clean = "AZ://c/a.parquet" },
            .{
                .path = "wasbs://c@exampleaccount.blob.core.windows.net/a.parquet?" ++ sas,
                .clean = "wasbs://c@exampleaccount.blob.core.windows.net/a.parquet",
            },
            .{
                .path = "exampleaccount.blob.core.windows.net/c/a.parquet?" ++ sas,
                .clean = "exampleaccount.blob.core.windows.net/c/a.parquet",
            },
        };
        for (cases) |c| {
            machine_diagnostics = false;
            StderrCap.len = 0;
            try std.testing.expectError(error.SchemaFailed, runSchemaChecked(gpa, std.testing.io, .empty, c.path));
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), c.clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);

            // And `--summary=json` error message hides it too.
            machine_diagnostics = true;
            zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
            diagnostic_len = 0;
            var diag: Diag = .{};
            Diag.setInput(&diag, c.path, error.FileNotFound);
            zpq.frontend.queryError(error.FileNotFound, &diag);
            var json_aw: std.Io.Writer.Allocating = .init(gpa);
            defer json_aw.deinit();
            try emitErrorTo(&json_aw.writer, error.FileNotFound);
            try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), c.clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), marker) == null);
        }
    }

    // 5. `std.log` (`cliLog` -> `remote_url.logFn`), `fanout` InputChanged, and failed write cause preservation.
    {
        machine_diagnostics = false;
        StderrCap.len = 0;
        const signed_in = "az://c/dir/plain.parquet?" ++ sas;
        cliLog(.err, .default, "InputChanged: '{s}'", .{signed_in});
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "InputChanged: 'az://c/dir/plain.parquet'") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);

        // `invoke.Pool.errorMessage` (shared by `zpq fanout` and the Lambda coordinator) also strips the SAS.
        var pool: zpq.io.invoke.Pool = undefined;
        try pool.init(gpa);
        defer pool.deinit();
        pool.changed_input.set(signed_in);
        var detail: [256]u8 = undefined;
        const msg = pool.errorMessage(std.testing.io, error.InputChanged, &detail);
        try std.testing.expectEqualStrings("InputChanged: 'az://c/dir/plain.parquet'", msg);
        try std.testing.expect(std.mem.indexOf(u8, msg, marker) == null);

        // Failed write message preserves the cause after the URL while hiding the signature.
        StderrCap.len = 0;
        cliLog(.warn, .default, "multipart sink: PUT az://c/fail.parquet?{s}: 403 AccessDenied", .{sas});
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/fail.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "403 AccessDenied") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);

        // Parser syntax error quoting `%3F` carrying `sig=` followed by `?snapshot=...` hides the signature.
        if (comptime build_options.enable_sql) {
            StderrCap.len = 0;
            const pct_sql = "SELECT * 'az://c/a.parquet%3Fsv=1&sig=" ++ marker ++ "?snapshot=2024'";
            try std.testing.expectError(error.SqlParseError, zpq.core.expr.sql_parser.parseSqlQuery(a, pct_sql));
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/a.parquet") != null);
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);
        }
    }
}

fn makeCliKvParquet(a: std.mem.Allocator, key: i64, val: i64, pad_bytes: usize) ![]u8 {
    const schema_mod = zpq.core.schema;
    const thrift = zpq.core.thrift;
    const encoder = zpq.core.writer.encoder;

    const k_elem: schema_mod.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "k",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const v_elem: schema_mod.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const pad_elem: schema_mod.SchemaElement = .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "pad",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var root = k_elem;
    root.type = null;
    root.repetition_type = null;
    root.name = "root";
    root.num_children = if (pad_bytes > 0) 3 else 2;

    var meta: schema_mod.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 1,
        .row_groups = .empty,
        .created_by = null,
    };
    try meta.schema.append(a, root);
    try meta.schema.append(a, k_elem);
    try meta.schema.append(a, v_elem);
    if (pad_bytes > 0) try meta.schema.append(a, pad_elem);

    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "PAR1");

    const ks = [_]i64{key};
    const vs = [_]i64{val};
    const k_enc = try encoder.encodeColumn(a, .{
        .values = .{ .i64 = .{ .values = &ks } },
        .schema_elem = &k_elem,
        .path_in_schema = &.{"k"},
        .codec = .UNCOMPRESSED,
    });
    const v_enc = try encoder.encodeColumn(a, .{
        .values = .{ .i64 = .{ .values = &vs } },
        .schema_elem = &v_elem,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
    });

    var rg: schema_mod.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 1 };

    const k_off = out.items.len;
    try out.appendSlice(a, k_enc.bytes);
    var k_cm = k_enc.meta;
    k_cm.path_in_schema = .empty;
    try k_cm.path_in_schema.append(a, "k");
    k_cm.data_page_offset += @intCast(k_off);
    try rg.columns.append(a, .{ .file_path = null, .file_offset = k_cm.data_page_offset, .meta_data = k_cm });
    rg.total_byte_size += k_cm.total_uncompressed_size;

    const v_off = out.items.len;
    try out.appendSlice(a, v_enc.bytes);
    var v_cm = v_enc.meta;
    v_cm.path_in_schema = .empty;
    try v_cm.path_in_schema.append(a, "v");
    v_cm.data_page_offset += @intCast(v_off);
    try rg.columns.append(a, .{ .file_path = null, .file_offset = v_cm.data_page_offset, .meta_data = v_cm });
    rg.total_byte_size += v_cm.total_uncompressed_size;

    if (pad_bytes > 0) {
        const pad = try a.alloc(u8, pad_bytes);
        @memset(pad, 'p');
        const pads = [_][]const u8{pad};
        const p_enc = try encoder.encodeColumn(a, .{
            .values = .{ .string = .{ .values = &pads } },
            .schema_elem = &pad_elem,
            .path_in_schema = &.{"pad"},
            .codec = .UNCOMPRESSED,
            .dictionary_bloom = false,
        });
        const p_off = out.items.len;
        try out.appendSlice(a, p_enc.bytes);
        var p_cm = p_enc.meta;
        p_cm.path_in_schema = .empty;
        try p_cm.path_in_schema.append(a, "pad");
        p_cm.data_page_offset += @intCast(p_off);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = p_cm.data_page_offset, .meta_data = p_cm });
        rg.total_byte_size += p_cm.total_uncompressed_size;
    }

    try meta.row_groups.append(a, rg);
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    try out.appendSlice(a, footer.bytes());
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(footer.bytes().len), .little);
    try out.appendSlice(a, &len_buf);
    try out.appendSlice(a, "PAR1");
    return out.items;
}

test "zpq schema says what is the matter with a local file, and doesn't read all of it for that" {
    const t = std.testing;
    const Said = struct {
        var buf: [1024]u8 = undefined;
        var len: usize = 0;
        fn write(s: []const u8) void {
            const n = @min(s.len, buf.len - len);
            @memcpy(buf[len..][0..n], s[0..n]);
            len += n;
        }
    };
    const before = zpq.core.remote_url.test_stderr_sink;
    const machine = machine_diagnostics;
    zpq.core.remote_url.test_stderr_sink = Said.write;
    machine_diagnostics = false;
    defer {
        zpq.core.remote_url.test_stderr_sink = before;
        machine_diagnostics = machine;
    }
    var arena_state: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    const short = "the file is truncated or too short for Parquet; obtain a complete copy";
    const other = "not a valid Parquet file; check the format or download a complete copy";
    for ([_]struct { []const u8, ?u64, []const u8 }{
        .{ "missing", null, "file not found; check the path and spelling" },
        .{ "empty", 0, short },
        .{ "tiny", 11, short },
        .{ "zeros", 12, other },
        .{ "large", 64 << 20, other },
    }) |case| {
        const name, const size, const why = case;
        const path = try std.fs.path.join(a, &.{ dir, name });
        if (size) |bytes| {
            const file = try tmp.dir.createFile(t.io, name, .{});
            defer file.close(t.io);
            try file.setLength(t.io, bytes);
        }
        var room: [64 << 10]u8 = undefined;
        var few: std.heap.FixedBufferAllocator = .init(&room);
        Said.len = 0;
        try t.expectError(error.SchemaFailed, runSchemaChecked(few.allocator(), t.io, .empty, path));
        const want = try std.fmt.allocPrint(a, "zpq schema: {s}: {s}\n", .{ path, why });
        try t.expectEqualStrings(want, Said.buf[0..Said.len]);
    }
}

test "CLI today's engine: same-blob snapshots and current version across JOIN and UNION ALL (small and >2 MiB)" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX loopback fake Azure");
    const gpa = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const tmp_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const out_path = try std.fs.path.join(a, &.{ tmp_path, "out.jsonl" });

    const snap1_ts = "2026-01-01T00:00:00.0000000Z";
    const snap2_ts = "2026-01-02T00:00:00.0000000Z";
    const marker = "CLI_MULTI_SNAP_MARKER";
    const sas = "sv=2023-11-03&sp=rl&spr=https,http&sig=" ++ marker;
    const base = "https://exampleaccount.blob.core.windows.net/ctr/dir/plain.parquet";

    for ([_]usize{ 0, 2_200_000 }) |pad_bytes| {
        const cur_bytes = try makeCliKvParquet(a, 1, 1, pad_bytes);
        const snap1_bytes = try makeCliKvParquet(a, 1, 7, pad_bytes);
        const snap2_bytes = try makeCliKvParquet(a, 1, 13, pad_bytes);
        if (pad_bytes > 0) try std.testing.expect(cur_bytes.len > (2 << 20));

        var fake: zpq.io.fake_azure.FakeAzure = undefined;
        try fake.start(gpa);
        defer fake.deinit();
        fake.account = "exampleaccount";
        try fake.putBlob("ctr", "dir/plain.parquet", cur_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap1_ts, snap1_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap2_ts, snap2_bytes, null);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);

        for ([_]bool{ true, false }) |use_sas| {
            const cur_url = if (use_sas)
                try std.fmt.allocPrint(a, "{s}?{s}", .{ base, sas })
            else
                base;
            const snap1_url = if (use_sas)
                try std.fmt.allocPrint(a, "{s}?snapshot={s}&{s}", .{ base, snap1_ts, sas })
            else
                try std.fmt.allocPrint(a, "{s}?snapshot={s}", .{ base, snap1_ts });
            const snap2_url = if (use_sas)
                try std.fmt.allocPrint(a, "{s}?snapshot={s}&{s}", .{ base, snap2_ts, sas })
            else
                try std.fmt.allocPrint(a, "{s}?snapshot={s}", .{ base, snap2_ts });

            if (use_sas) {
                fake.auth_mode = .sas;
                fake.expected_sas = sas;
            } else {
                fake.auth_mode = .shared_key;
                fake.expected_shared_key = "dGVzdGtleQ==";
            }
            const sas_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
            const key_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount", "AZURE_STORAGE_KEY=dGVzdGtleQ==" };
            const env: std.process.Environ = .{ .block = .{ .slice = if (use_sas) &sas_env else &key_env } };

            const cases = [_]struct { sql: []const u8, want: []const u8 }{
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap1_url, cur_url }),
                    .want = "{\"a\":7,\"b\":1}\n",
                },
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ cur_url, snap1_url }),
                    .want = "{\"a\":1,\"b\":7}\n",
                },
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap1_url, snap2_url }),
                    .want = "{\"a\":7,\"b\":13}\n",
                },
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap2_url, snap1_url }),
                    .want = "{\"a\":13,\"b\":7}\n",
                },
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT sum(v) AS s FROM (SELECT v FROM '{s}' UNION ALL SELECT v FROM '{s}')", .{ snap1_url, cur_url }),
                    .want = "{\"s\":8}\n",
                },
                .{
                    .sql = try std.fmt.allocPrint(a, "SELECT sum(v) AS s FROM (SELECT v FROM '{s}' UNION ALL SELECT v FROM '{s}')", .{ snap1_url, snap2_url }),
                    .want = "{\"s\":20}\n",
                },
            };

            for (cases) |c| {
                var pool: QueryPool = .{ .gpa = gpa, .io = std.testing.io };
                defer pool.deinit();
                var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = QueryPool.ensure };
                var opts: QueryOptions = .{
                    .query = c.sql,
                    .output = out_path,
                    .format = .jsonl,
                    .pool_registry = &registry,
                };
                defer opts.deinit(gpa);
                var diag: Diag = .{};
                const init: std.process.Init = .{
                    .gpa = gpa,
                    .arena = &arena_state,
                    .io = std.testing.io,
                    .minimal = .{ .args = .{ .vector = &.{} }, .environ = env },
                    .environ_map = undefined,
                    .preopens = .empty,
                };
                try runParsed(init, &opts, &diag, a);
                const got = try zpq.local_fs.readFile(gpa, out_path);
                defer gpa.free(got);
                try std.testing.expectEqualStrings(c.want, got);
            }
        }
    }
}

test "ProfileOut checkCollisions rejects literal, ./, absent -o, and resolved glob inputs" {
    const t = std.testing;
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", t.allocator);
    defer t.allocator.free(dir);
    const inp = try std.fs.path.join(t.allocator, &.{ dir, "spine.parquet" });
    defer t.allocator.free(inp);
    const inp_alias = try std.fmt.allocPrint(t.allocator, "{s}/./spine.parquet", .{dir});
    defer t.allocator.free(inp_alias);
    const out_absent = try std.fs.path.join(t.allocator, &.{ dir, "alias.parquet" });
    defer t.allocator.free(out_absent);
    const out_alias = try std.fmt.allocPrint(t.allocator, "{s}/./alias.parquet", .{dir});
    defer t.allocator.free(out_alias);
    const safe_trace = try std.fs.path.join(t.allocator, &.{ dir, "trace.json" });
    defer t.allocator.free(safe_trace);

    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = inp }).checkCollisions(null, &.{inp}, null));
    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = inp_alias }).checkCollisions(null, &.{inp}, null));
    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = out_alias }).checkCollisions(out_absent, &.{}, null));
    try (ProfileOut{ .trace_path = safe_trace }).checkCollisions(out_absent, &.{inp}, null);
    try (ProfileOut{ .trace_path = safe_trace }).checkCollisions("-", &.{inp}, null);

    const out_redir = try std.fs.path.join(t.allocator, &.{ dir, "out.parquet" });
    defer t.allocator.free(out_redir);
    const out_redir_alias = try std.fmt.allocPrint(t.allocator, "{s}/./out.parquet", .{dir});
    defer t.allocator.free(out_redir_alias);
    const other_file = try std.fs.path.join(t.allocator, &.{ dir, "other.json" });
    defer t.allocator.free(other_file);
    const out_fd = try local_fs.createFile(out_redir);
    defer local_fs.close(out_fd);
    try local_fs.writeAll(out_fd, "PAR1");
    const other_fd = try local_fs.createFile(other_file);
    try local_fs.writeAll(other_fd, "{}");
    local_fs.close(other_fd);

    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = out_redir_alias }).checkCollisions(null, &.{}, out_fd));
    try t.expectEqual(@as(u8, 2), queryExitCode(error.BadArgs, false));
    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = out_redir_alias }).checkCollisions("-", &.{}, out_fd));
    try t.expectError(error.BadArgs, (ProfileOut{ .trace_path = out_redir_alias }).checkCollisions(out_absent, &.{}, out_fd));
    try (ProfileOut{ .trace_path = safe_trace }).checkCollisions(null, &.{}, out_fd);
    try (ProfileOut{ .trace_path = other_file }).checkCollisions(null, &.{}, out_fd);

    const kept = try local_fs.readFile(t.allocator, out_redir);
    defer t.allocator.free(kept);
    try t.expectEqualStrings("PAR1", kept);
    var it = tmp.dir.iterate();
    while (try it.next(t.io)) |entry| {
        try t.expect(!std.mem.endsWith(u8, entry.name, ".zpq-tmp"));
    }
}

test "UPDATE reports the same condition error and hint as SELECT" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    const t = std.testing;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/json_escape.parquet", tmp.dir, "bytes.parquet", t.io, .{});
    const path = try tmp.dir.realPathFileAlloc(t.io, "bytes.parquet", t.allocator);
    defer t.allocator.free(path);
    const saved = zpq.frontend.diagnostic_fn;
    zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
    defer {
        zpq.frontend.diagnostic_fn = saved;
        diagnostic_len = 0;
    }

    // b is BYTE_ARRAY without a STRING annotation.
    const select = try std.fmt.allocPrint(t.allocator, "SELECT x FROM '{s}' WHERE b < 5", .{path});
    defer t.allocator.free(select);
    var diag: Diag = .{};
    var query: zpq.spine.Query = undefined;
    try t.expectError(error.TypeMismatch, query.init(t.allocator, select, .{}, null, &diag));
    diagnostic_len = 0;
    zpq.frontend.queryError(error.TypeMismatch, &diag);
    const expected = try t.allocator.dupe(u8, diagnostic_buffer[0..diagnostic_len]);
    defer t.allocator.free(expected);
    try t.expect(std.mem.indexOf(u8, expected, "quote the number") != null);

    const sql = try std.fmt.allocPrint(t.allocator, "UPDATE '{s}' SET x = 1 WHERE b < 5", .{path});
    defer t.allocator.free(sql);
    var stmt: zpq.spine.update.Statement = undefined;
    try t.expect(try stmt.init(t.allocator, sql, .{}));
    defer stmt.deinit();
    diag = .{};
    try t.expectError(error.TypeMismatch, runUpdate(&stmt, t.io, &.{}, &diag));
    diagnostic_len = 0;
    zpq.frontend.queryError(error.TypeMismatch, &diag);
    try t.expectEqualStrings(expected, diagnostic_buffer[0..diagnostic_len]);
}

test "CLI exit codes and --summary=json match S3 equivalents for Azure and gs:// errors" {
    const t = std.testing;
    // Exit codes stay identical to S3's equivalent cases.
    try t.expectEqual(@as(u8, 2), queryExitCode(error.BadS3Url, false));
    try t.expectEqual(@as(u8, 2), queryExitCode(error.BadOutputUrl, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.NoCredentials, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.DnsFailed, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.OpenFailed, false));

    const saved_machine = machine_diagnostics;
    const saved_fn = zpq.frontend.diagnostic_fn;
    machine_diagnostics = true;
    zpq.frontend.diagnostic_fn = captureSqlDiagnostic;
    defer {
        machine_diagnostics = saved_machine;
        zpq.frontend.diagnostic_fn = saved_fn;
    }

    const secret = "CLI_SAS_SECRET_777";
    const cases = [_]struct {
        err: anyerror,
        input: []const u8,
        cause: ?anyerror = null,
        need: []const u8,
        forbid: []const u8,
    }{
        .{
            .err = error.BadS3Url,
            .input = "az://my-container/file.parquet?sv=2022-11-02&sig=" ++ secret,
            .need = "invalid Azure URL 'az://my-container/file.parquet'",
            .forbid = secret,
        },
        .{
            .err = error.NoCredentials,
            .input = "abfss://c@acct.dfs.core.windows.net/file.parquet?sv=2022-11-02&sig=" ++ secret,
            .need = "Azure credentials are missing for abfss://c@acct.dfs.core.windows.net/file.parquet;",
            .forbid = secret,
        },
        .{
            .err = error.DnsFailed,
            .input = "az://my-container/file.parquet",
            .need = "could not resolve the Azure storage host for az://my-container/file.parquet (DnsFailed)",
            .forbid = "failed after the request was sent",
        },
        .{
            .err = error.OpenFailed,
            .input = "gs://my-bucket/file.parquet",
            .cause = error.FileNotFound,
            .need = "S3_ENDPOINT_URL=https://storage.googleapis.com",
            .forbid = "FileNotFound",
        },
    };
    for (cases) |case| {
        diagnostic_len = 0;
        var diag: Diag = .{};
        Diag.setInput(&diag, case.input, case.cause);
        zpq.frontend.queryError(case.err, &diag);
        var buf: std.Io.Writer.Allocating = .init(t.allocator);
        defer buf.deinit();
        try emitErrorTo(&buf.writer, case.err);
        const json = buf.written();
        try t.expect(std.mem.indexOf(u8, json, case.need) != null);
        try t.expect(std.mem.indexOf(u8, json, case.forbid) == null);
        try t.expect(std.mem.indexOf(u8, json, "zpq query:") == null);
    }
}

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}
