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
const Stdout = @import("stdout.zig").Stdout;
const local_fs = zpq.local_fs;
const Diag = zpq.core.diag.Diag;

const help = @import("help.zig");

var machine_diagnostics = false;
/// What a command with `--summary=json` says: its JSON error has it.
var said: zpq.frontend.Said = .{};

/// People read messages as they come and whole.
fn reporter() zpq.frontend.Report {
    return if (machine_diagnostics) said.report() else .{};
}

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

pub fn diagnosticPrint(comptime fmt: []const u8, args: anytype) void {
    reporter().print(fmt, args);
}

fn emitErrorTo(w: anytype, err: anyerror) !void {
    try w.writeAll("{\"type\":\"error\",\"ok\":false,\"code\":\"");
    try zpq.core.json_string.writeJsonString(w, @errorName(err));
    try w.writeAll("\",\"message\":\"");
    try zpq.core.json_string.writeRedactedJsonString(w, said.textOf(err));
    try w.writeAll("\"}\n");
}

fn emitError(err: anyerror) !void {
    var w: Stdout = .{ .fd = std.Io.File.stderr().handle };
    try emitErrorTo(&w, err);
    try w.flush();
}

const WinConsole = struct {
    var saved_cp: std.atomic.Value(u32) = .init(0);

    const api = struct {
        const w = std.os.windows;
        extern "kernel32" fn GetConsoleMode(w.HANDLE, *u32) callconv(.winapi) w.BOOL;
        extern "kernel32" fn GetConsoleOutputCP() callconv(.winapi) u32;
        extern "kernel32" fn SetConsoleOutputCP(u32) callconv(.winapi) w.BOOL;
    };

    fn isConsole(handle: local_fs.fd_t) bool {
        var mode: u32 = 0;
        return api.GetConsoleMode(handle, &mode).toBool();
    }

    fn init() void {
        if (comptime @import("builtin").os.tag != .windows) return;
        if (!isConsole(std.Io.File.stdout().handle) and !isConsole(std.Io.File.stderr().handle)) return;
        const prev = api.GetConsoleOutputCP();
        if (prev != 0 and prev != 65001 and api.SetConsoleOutputCP(65001).toBool()) {
            saved_cp.store(prev, .monotonic);
        }
    }

    fn restore() void {
        if (comptime @import("builtin").os.tag != .windows) return;
        const prev = saved_cp.swap(0, .monotonic);
        if (prev != 0) _ = api.SetConsoleOutputCP(prev);
    }
};

pub fn main(init: std.process.Init) void {
    WinConsole.init();
    defer WinConsole.restore();
    runMain(init) catch |err| {
        if (err == error.BrokenPipe) exitWith(141);
        zpq.core.remote_url.stderrPrint("zpq: {s}\n", .{zpq.frontend.failureMessage(err)});
        exitWith(1);
    };
}

fn exitWith(code: u8) noreturn {
    WinConsole.restore();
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
    var iter = if (@import("builtin").os.tag == .windows) try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa) else std.process.Args.Iterator.init(init.minimal.args);
    defer if (@import("builtin").os.tag == .windows) iter.deinit();
    _ = iter.next(); // skip program name
    // Fan-out shares its coordinator with the Lambda entry point.
    const cmd = iter.next() orelse {
        try printHelp(.zpq);
        return;
    };
    if (std.mem.eql(u8, cmd, "info")) {
        if (iter.next()) |arg| {
            if (help.asked(arg)) return printHelp(.info);
            diagnosticPrint("zpq info: takes no arguments; see `zpq info --help`\n", .{});
            exitWith(2);
        }
        var aw: std.Io.Writer.Allocating = .init(gpa);
        defer aw.deinit();
        try writeInfo(&aw.writer, init.minimal.environ);
        var ws: Stdout = .{};
        try ws.writeAll(aw.written());
        try ws.flush();
        return;
    }
    if (std.mem.eql(u8, cmd, "fanout")) {
        const result = @import("fanout.zig").run(init, &iter, gpa) catch |err| {
            if (err == error.BadArgs) exitWith(2);
            if (err == error.FanoutFailed) exitWith(1); // It has said why.
            return err;
        };
        defer gpa.free(result);
        var out: Stdout = .{};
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
        var ws: Stdout = .{};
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
            zpq.frontend.queryError(reporter(), err, &diag);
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
    if (std.mem.eql(u8, cmd, "repack")) {
        var diag: Diag = .{};
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        runRepack(init, &iter, &diag, arena.allocator()) catch |err| {
            if (err == error.BrokenPipe) exitWith(141);
            if (err != error.BadArgs) {
                var cap: zpq.frontend.Said = .{};
                zpq.frontend.queryError(cap.report(), err, &diag);
                diagnosticPrint("zpq repack: {s}\n", .{cap.textOf(err)});
            }
            exitWith(queryExitCode(err, diag.execution_started));
        };
        local_fs.releaseLeft();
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
    var ws: Stdout = .{};
    try ws.writeAll(help.text(page));
    try ws.flush();
}

const CliFormat = enum { csv, jsonl, json, parquet, arrow };

const QueryOptions = struct {
    inputs_raw: std.ArrayList([]const u8) = .empty,
    output: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    columns_csv: ?[]const u8 = null,
    select: ?[]const u8 = null,
    aggregate: ?[]const u8 = null,
    explain: bool = false,
    /// Not in the help: start every worker, however little there is to do, so that tests with small files see
    /// what several do.
    all_workers: bool = false,
    query: ?[]const u8 = null,
    fsync: bool = zpq.output_publication.default_fsync,
    codec: ?schema.CompressionCodec = null,
    parquet_version: schema.ParquetVersion = .v2,
    compress_priority: zpq.core.parquet.compression.CompressPriority = .size,
    parallelism: usize = 0,
    scan_all: bool = false,
    trust_stats: bool = false,
    format: ?CliFormat = null,
    summary: bool = false,
    limit: ?usize = null,
    max_memory: ?usize = null,
    /// How deep the query's expressions may nest, as DuckDB counts them (`core/limits`); stage queries inherit it.
    max_expression_depth: u32 = zpq.core.limits.default.max_expression_depth,
    row_group: ?zpq.engine.parquet.Cuts = null,
    group_by: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    profile_out: ProfileOut = .{},
    bloom_filters_enabled: bool = true,
    bloom_filters: std.ArrayList(zpq.engine.parquet.BloomSpec) = .empty,
    input_format: zpq.engine.InputFormat = .auto,
    csv: zpq.core.csv.plan.Options = .{},
    csv_nulls: std.ArrayList([]const u8) = .empty,
    csv_types: std.ArrayList(zpq.core.csv.plan.Options.Pinned) = .empty,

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

    /// Refuses what can't be asked for together.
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
                self.codec = parseCodec(v) orelse {
                    diagnosticPrint("zpq query: invalid codec: {s}\n", .{v});
                    return error.BadArgs;
                };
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
                self.compress_priority = std.meta.stringToEnum(zpq.core.parquet.compression.CompressPriority, v) orelse {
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
                self.input_format = std.meta.stringToEnum(zpq.engine.InputFormat, v) orelse {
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
                try self.bloom_filters.append(gpa, zpq.engine.parquet.BloomSpec.parse(v) catch {
                    diagnosticPrint("zpq query: invalid --bloom-filter: {s} (want COL or COL:FPP, 0 < FPP < 1)\n", .{v});
                    return error.BadArgs;
                });
            } else if (std.mem.eql(u8, tok, "--scan-all")) {
                self.scan_all = true; // valueless: disable all stats shortcuts, decode everything
            } else if (std.mem.eql(u8, tok, "--trust-stats")) {
                self.trust_stats = true; // valueless: opt in to stats-as-answer for min/max/sum
            } else if (std.mem.eql(u8, tok, "--cache") or
                std.mem.eql(u8, tok, "--fast-levels") or
                std.mem.eql(u8, tok, "--unordered"))
            {
                // Accepted for 0.6 CLI compatibility and ignored: local reads always use the page cache,
                // null-free pages always take the fast level path, and output stays deterministic.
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
                const n = std.fmt.parseInt(usize, v, 10) catch 0;
                if (n == 0) {
                    diagnosticPrint("zpq query: invalid --row-group-size: {s} (a positive number of rows)\n", .{v});
                    return error.BadArgs;
                }
                var rg = self.row_group orelse zpq.engine.parquet.Cuts{};
                rg.rows = n;
                self.row_group = rg;
            } else if (std.mem.eql(u8, tok, "--row-group-bytes")) {
                const v = iter.next() orelse {
                    diagnosticPrint("zpq query: --row-group-bytes requires a value\n", .{});
                    return error.BadArgs;
                };
                const n = zpq.core.system.parseSizeString(v) catch 0;
                if (n == 0) {
                    diagnosticPrint("zpq query: invalid --row-group-bytes: {s} (examples: 64MB, 1GB)\n", .{v});
                    return error.BadArgs;
                }
                var rg = self.row_group orelse zpq.engine.parquet.Cuts{};
                rg.bytes = n;
                self.row_group = rg;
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

/// How the query's text is admitted: the depth limit and the memory its parse may hold, which is the query's
/// `--max-memory`.
fn admission(options: *const QueryOptions, env: std.process.Environ) zpq.engine.Admit {
    return .{
        .limits = .{ .max_expression_depth = options.max_expression_depth },
        .max_memory = options.max_memory orelse zpq.core.system.discoverAvailableMemory(env),
        .knob = .flag,
        .report = reporter(),
    };
}

fn checkOutputUrl(out_path: []const u8, diag: *Diag) !void {
    switch (zpq.core.remote_url.classifyAzureOpenQuery(out_path)) {
        .damaged_sas => {
            Diag.setInput(diag, out_path, error.DamagedAzureSas);
            return error.DamagedAzureSas;
        },
        .params => {
            Diag.setInput(diag, out_path, error.BadOutputUrl);
            return error.BadOutputUrl;
        },
        else => {},
    }
}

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
    if (options.output) |out_path| try checkOutputUrl(out_path, diag);
    try options.checkTogether();
    if (comptime !build_options.enable_sql) if (options.query) |sql| {
        diagnosticPrint("zpq: this build has no SQL frontend — `query` ({s}) needs a build with -Dsql=true\n", .{sql});
        return error.SqlNotCompiledIn;
    };
    if (comptime build_options.enable_sql) if (options.query) |sql| {
        if (zpq.engine.update.Statement.starts(sql)) {
            const admit = admission(&options, init.minimal.environ);
            var stmt: zpq.engine.update.Statement = undefined;
            if (try stmt.init(gpa, sql, admit)) {
                defer stmt.deinit();
                return runUpdate(&stmt, init.io, &options, diag);
            }
        }
    };
    return runEngine(init, gpa, &options, diag, arena);
}

fn engineSetup(options: *const QueryOptions, env: std.process.Environ) struct {
    workers: usize,
    memory: ?usize,
    meta: ?zpq.profile.Meta,
} {
    var workers = options.parallelism;
    var meta: ?zpq.profile.Meta = null;
    if (options.profile_out.wanted()) {
        var m = zpq.profile.Meta.discover(env);
        if (options.parallelism > 0) {
            m.machine.workers = options.parallelism;
            m.machine.worker_reason = .explicit;
        } else workers = m.machine.workers;
        if (options.max_memory) |mm| {
            m.machine.memory = mm;
            m.machine.memory_reason = .explicit;
        }
        m.s3_in_flight = zpq.io.s3.inFlight(env);
        m.s3_in_flight_env = zpq.core.system.winEnvValue(env, "ZPQ_S3_IN_FLIGHT") != null;
        meta = m;
    } else if (workers == 0) {
        workers = zpq.core.system.discoverAvailableParallelism(env);
    }
    // Keep options.max_memory as-is so profiling never turns an unbudgeted query into an explicitly limited one.
    return .{ .workers = workers, .memory = options.max_memory, .meta = meta };
}

fn runEngine(
    init: std.process.Init,
    gpa: std.mem.Allocator,
    options: *const QueryOptions,
    diag: *Diag,
    arena: std.mem.Allocator,
) !void {
    const env = init.minimal.environ;
    const admit = admission(options, env);
    if (options.summary and options.profile_out.summary == .text) {
        diagnosticPrint("zpq query: --summary=json requires --profile-summary=json\n", .{});
        return error.BadArgs;
    }
    var profile_out = options.profile_out;
    defer profile_out.close();
    if (profile_out.wanted() and comptime !zpq.profile.enabled) {
        diagnosticPrint("zpq query: this build has no profiler (built with -Dprofile=false)\n", .{});
        return error.BadArgs;
    }
    const setup = engineSetup(options, env);
    const stdout_answer = options.explain or options.output == null or std.mem.eql(u8, options.output.?, "-");
    try profile_out.checkCollisions(options.output, &.{}, if (stdout_answer) std.Io.File.stdout().handle else null);
    var profiler: ?*zpq.profile.Profiler = null;
    defer if (profiler) |p| p.destroy();
    var memory_reserve: usize = 0;
    if (setup.meta) |found| {
        try profile_out.open(init.io);
        var meta = found;
        meta.query = try commandLine(arena, init.minimal.args);
        const prof_opts = zpq.profile.Options.forBudget(meta.machine.memory);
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
    var transport: zpq.engine.Transport = .{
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
    try @import("query.zig").run(gpa, init.io, .{
        .sql = options.query,
        .flags = if (options.query != null) null else .{
            .inputs = options.inputs_raw.items,
            .columns = options.columns_csv,
            .select = options.select,
            .filter = options.filter,
            .group_by = options.group_by,
            .aggregate = options.aggregate,
            .column_order = options.column_order,
        },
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
        .workers = setup.workers,
        .all_workers = options.all_workers,
        .memory = setup.memory,
        .memory_reserve = memory_reserve,
        .admit = admit,
        .explain = options.explain,
        .summary = options.summary,
        .profile_path = options.profile_out.trace_path,
        .profiler = profiler,
        .before_summary = if (profiler != null) .{ .ctx = &before_ctx, .call = BeforeSummary.call } else null,
    }, &transport, diag);
}

/// `COL:TYPE[,COL:TYPE...]`; a DECIMAL(p,s)'s comma is inside its parentheses.
fn parseCsvTypes(
    gpa: std.mem.Allocator,
    spec: []const u8,
    out: *std.ArrayList(zpq.core.csv.plan.Options.Pinned),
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

fn runUpdate(stmt: *zpq.engine.update.Statement, io: std.Io, options: *const QueryOptions, diag: *Diag) !void {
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
    var problem: zpq.engine.update.Problem = .{};
    stmt.programs.diag = diag;
    const s = zpq.engine.update.run(stmt, io, .{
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
    var w: Stdout = .{ .fd = std.Io.File.stderr().handle };
    try w.writeAll("{\"type\":\"summary\",\"ok\":true,\"statement\":\"update\",\"output\":");
    if (s.unchanged) try w.writeAll("null") else {
        try w.writeByte('"');
        try zpq.core.json_string.writeRedactedJsonString(&w, zpq.core.remote_url.stripQuery(output orelse stmt.parsed.target));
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

/// What only a query, an option or a URL is refused for, and only before the query starts. Every other error exits
/// with 1: it is about a file, a value or the memory, or a running query can end with it too.
const refusals = [_][]const u8{
    "BadArgs",                  "NoInputs",                     "SqlNotCompiledIn",          "UnknownColumn",                "UnknownFunction",           "UnknownAggFunc",
    "WrongArity",               "EmptyExpr",                    "EmptyAggregate",            "EmptyColumnList",              "UnexpectedChar",            "UnexpectedEnd",
    "BadNumber",                "UnterminatedString",           "TypeMismatch",              "ExpectedLParen",               "ExpectedRParen",            "ExpectedIdentifier",
    "ExpectedWhere",            "ExpectedAggFunc",              "StarOnlyValidInCount",      "TrailingTokens",               "BadAggArg",                 "AggregateMutexWithSelect",
    "DuplicateOutputColumn",    "AmbiguousOutputColumn",        "AmbiguousColumn",           "ExpressionTooDeep",            "GroupKeyAliasRequired",     "SqlParseError",
    "LimitNotSupported",        "DistinctNotSupported",         "HavingNotSupported",        "MixedSelectNotSupported",      "UnsupportedStatement",      "SubqueryNotSupported",
    "WindowNotSupported",       "ColumnMustBeGrouped",          "BadOutputUrl",              "DamagedAzureSas",              "BadOperator",               "BadValue",
    "BloomFilterNeedsRows",     "BloomFilterUnsupportedColumn", "Unsigned64Operand",         "NullableNotSupported",         "NestedNotSupported",        "UnbalancedParentheses",
    "FilterTooDeep",            "UnsupportedCase",              "UnsupportedType",           "DecimalScaleTooLarge",         "SelectAliasRequired",       "ColumnsNotSupported",
    "ColumnsNoMatch",           "ColumnsExcludeMissing",        "WindowArgumentType",        "MultipleStatements",           "AggregateInWhere",          "WindowRangeKey",
    "WindowRangeCast",          "MissingTableName",             "UnsupportedAggType",        "UnlabelledColumn",             "INT96ReencodeNotSupported", "NestedReencodeNotSupported",
    "NestedFilterNotSupported", "ModuloNotSupported",           "ExpressionInPredicate",     "NestedColumnSelected",         "UnsupportedDatePart",       "InvalidRegex",
    "UnsupportedRegex",         "RegexTooBig",                  "TypedLiteralColumn",        "BadInterval",                  "IntervalNotSupported",      "TemporalOutOfRange",
    "IlikePatternNotAscii",     "UpdateWithoutWhere",           "UnparseError",              "SetOperationAll",              "SetOperationByName",        "SetOperationOrder",
    "SetOperationNesting",      "InputOutputSame",              "OutputNotRegular",          "NoFiles",                      "GroupingSetsNesting",       "GroupingSetsGrouping",
    "GroupingSetsTooMany",      "CteRecursive",                 "CteDuplicate",              "CteCircular",                  "LateralNotSupported",       "QueryTooDeep",
    "UnsupportedQuery",         "UnsupportedColumn",            "UnsupportedStep",           "BadSetting",                   "JoinKeyType",               "JoinKeyTypeMismatch",
    "UnsupportedJoin",          "UnsupportedAggregate",         "FloatArithmeticComparison", "SetOperationColumns",          "SetOperationTypes",         "WindowDefaultType",
    "WindowTimestampDefault",   "BadS3Url",                     "CsvRemoteInput",            "ArrowLogicalTypeNotSupported", "InvalidVectorLiteral",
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
            var w: Stdout = .{ .fd = std.Io.File.stderr().handle };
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

/// Expand one `zpq inspect` argument via the shared engine glob path. Plain paths/URLs pass through so `inspect.zig`
/// handles per-file errors (including JSON error entries); remote globs report errors with `zpq inspect:`.
fn expandInspectArg(
    transport: *zpq.engine.Transport,
    arena: std.mem.Allocator,
    arg: []const u8,
    to: zpq.frontend.Report,
) ![]const []const u8 {
    const clean = zpq.core.remote_url.stripQuery(arg);
    if (std.mem.indexOfScalar(u8, clean, '*') == null) return arena.dupe([]const u8, &.{try arena.dupe(u8, arg)});
    const expanded = zpq.engine.expandGlob(transport, arena, arg, to) catch |err| {
        if (err == error.BadArgs) {
            zpq.core.remote_url.reportUnsupportedGlob(to, "zpq inspect", arg);
            return error.BadArgs;
        }
        if (!zpq.core.remote_url.isRemoteUrl(arg)) return err;
        switch (err) {
            error.NoFiles => {
                to.print("zpq inspect: no matches for {s}; check the basename wildcard\n", .{clean});
                return error.BadArgs;
            },
            else => {
                var diag: zpq.core.diag.Diag = .{ .input = arg };
                transport.explain(err, &diag);
                if (diag.detail == .s3_request) to.print("zpq inspect: {f}\n", .{diag.detail.s3_request}) else to.print("zpq inspect: {s}: {s}\n", .{ clean, zpq.frontend.failureMessageFor(clean, err) });
                return error.InspectionFailed;
            },
        }
    };
    if (expanded.len == 0) {
        to.print("zpq inspect: no matches for {s}; check the basename wildcard\n", .{clean});
        return error.BadArgs;
    }
    const out = try arena.alloc([]const u8, expanded.len);
    for (expanded, out) |addr, *dst| dst.* = addr.open;
    return out;
}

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

    var w: Stdout = .{};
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

    const levels = meta.storedLevels(cm.leaf) orelse return "bad_schema";
    const num_rows: usize = @intCast(cm.num_values);

    // FIXED_LEN_BYTE_ARRAY needs its fixed width so the reader uses the
    // fixed-len (not length-prefixed) decoder. 0 for everything else.
    const flba_tl: usize = if (cm.type == .FIXED_LEN_BYTE_ARRAY) blk: {
        const se = meta.storedSchema(cm.leaf);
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
    var w: Stdout = .{};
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

fn writeJsonString(w: *Stdout, s: []const u8) !void {
    try zpq.core.json_string.writeJsonString(w, s);
}

fn readFile(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return local_fs.readFile(allocator, path) catch |err| switch (err) {
        error.OutOfMemory, error.ShortRead => err,
        error.NameTooLong => error.PathTooLong,
        else => error.OpenFailed,
    };
}

fn printLogicalType(ws: *Stdout, lt: schema.LogicalType) !void {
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
        .FINITE_VECTOR => |fv| try ws.print("FINITE_VECTOR({d})", .{fv.num_elements}),
    }
}

fn printLogicalOrConverted(ws: *Stdout, leaf: schema_tree.PrimitiveNode) !void {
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
        var transport: zpq.engine.Transport = .{ .gpa = gpa, .io = io, .env = env };
        defer transport.deinit();
        meta = zpq.engine.remoteFooter(&transport, arena, path) catch |err| {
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

    var ws: Stdout = .{};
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
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var transport: zpq.engine.Transport = .{ .gpa = gpa, .io = init.io, .env = init.minimal.environ };
    defer transport.deinit();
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
            const expanded = try expandInspectArg(&transport, arena, arg, reporter());
            try paths.appendSlice(arena, expanded);
        }
    }
    if (paths.items.len == 0) return error.NoInputs;
    var ws: Stdout = .{};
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
            if (i != 0) try ws.writeByte('\n');
            try writeInspectText(&ws, display_path, report);
        }
    }
    if (json) try ws.writeAll("]}\n");
    try ws.flush();
    if (failures != 0) return error.InspectionFailed;
}

pub fn writeInspectText(ws: anytype, display_path: []const u8, report: @import("inspect.zig").Report) !void {
    try ws.print("{s}\n", .{display_path});
    try writeFacts(ws, report.rows, report.bytes, report.row_groups.len);
    try ws.print("\n{s}\n", .{report.finding.summary});
    if (report.finding.detail) |d| try ws.print("{s}\n", .{d});
    if (report.finding.loses) |note| try ws.print("{s}\n", .{note});
    if (report.finding.command) |cmd_line|
        try ws.print("{s}\n  {s}\n", .{ report.finding.action.?, cmd_line })
    else if (!std.mem.eql(u8, report.finding.kind, "none")) if (report.finding.repack_blocked) |why|
        try ws.print("zpq repack cannot rewrite this file: {s}.\n", .{why});
    const dp = report.data_pages;
    const pg = if (std.mem.eql(u8, dp, "v1")) " (V1 pages)" else if (std.mem.eql(u8, dp, "v2"))
        " (V2 pages)"
    else if (std.mem.eql(u8, dp, "mixed")) " (V1 and V2 pages)" else "";
    if (report.parquet_version == 1 and std.mem.eql(u8, dp, "v1"))
        try ws.writeAll("\n  Parquet v1")
    else
        try ws.print("\n  Parquet footer v{d}{s}", .{ report.parquet_version, pg });
    try ws.print("; created_by: {s}\n", .{report.created_by orelse "unknown"});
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
    try ws.writeAll("  Use --format json for full types/offsets/encodings (add --detail for pages/indexes).\n");
}

fn parseCodec(v: []const u8) ?schema.CompressionCodec {
    if (std.ascii.eqlIgnoreCase(v, "snappy")) return .SNAPPY;
    if (std.ascii.eqlIgnoreCase(v, "zstd")) return .ZSTD;
    if (std.ascii.eqlIgnoreCase(v, "gzip")) return .GZIP;
    if (std.ascii.eqlIgnoreCase(v, "lz4") or std.ascii.eqlIgnoreCase(v, "lz4_raw")) return .LZ4_RAW;
    if (std.ascii.eqlIgnoreCase(v, "uncompressed")) return .UNCOMPRESSED;
    return null;
}

fn codecLabel(codec: schema.CompressionCodec) []const u8 {
    return switch (codec) {
        .SNAPPY => "Snappy",
        .ZSTD => "Zstd",
        .GZIP => "gzip",
        .LZ4, .LZ4_RAW => "LZ4",
        .UNCOMPRESSED => "uncompressed",
        else => @tagName(codec),
    };
}

fn writeFacts(ws: anytype, rows: anytype, bytes: u64, groups: usize) !void {
    var buf: [32]u8 = undefined;
    const d = try std.fmt.bufPrint(&buf, "{d}", .{rows});
    for (d, 0..) |ch, idx| {
        if (idx > 0 and d[0] != '-' and (d.len - idx) % 3 == 0) try ws.writeByte(',');
        try ws.writeByte(ch);
    }
    try ws.print(" row{s} · ", .{if (rows == 1) "" else "s"});
    const f: f64 = @floatFromInt(bytes);
    if (bytes >= 1_000_000_000)
        try ws.print("{d:.1} GB", .{f / 1e9})
    else if (bytes >= 10_000_000)
        try ws.print("{d:.0} MB", .{f / 1e6})
    else if (bytes >= 1_000_000)
        try ws.print("{d:.1} MB", .{f / 1e6})
    else if (bytes >= 1_000)
        try ws.print("{d:.1} KB", .{f / 1e3})
    else
        try ws.print("{d} B", .{bytes});
    try ws.print(" · {d} row group{s}", .{ groups, if (groups == 1) "" else "s" });
}

fn repackArgErr(comptime fmt: []const u8, args: anytype) error{BadArgs} {
    diagnosticPrint("zpq repack: " ++ fmt ++ "\n", args);
    return error.BadArgs;
}

fn runRepack(init: std.process.Init, iter: *std.process.Args.Iterator, diag: *Diag, arena: std.mem.Allocator) !void {
    const inspect_mod = @import("inspect.zig");
    const gpa = zpq.core.memory.processAllocator(init.gpa);
    var in_path: ?[]const u8 = null;
    var out_path: ?[]const u8 = null;
    var codec_opt: ?schema.CompressionCodec = null;
    var workers: usize = 0;
    var max_memory: ?usize = null;
    var fsync = zpq.output_publication.default_fsync;
    while (iter.next()) |tok| {
        if (help.asked(tok)) return printHelp(.repack);
        if (std.mem.eql(u8, tok, "-o") or std.mem.eql(u8, tok, "--output")) {
            out_path = iter.next() orelse return repackArgErr("--output requires a value", .{});
        } else if (std.mem.eql(u8, tok, "--codec")) {
            const v = iter.next() orelse return repackArgErr("--codec requires a value", .{});
            codec_opt = parseCodec(v) orelse return repackArgErr("invalid codec: {s}", .{v});
        } else if (std.mem.eql(u8, tok, "-j") or std.mem.eql(u8, tok, "--threads")) {
            const v = iter.next() orelse return repackArgErr("--threads requires a value", .{});
            workers = std.fmt.parseInt(usize, v, 10) catch return repackArgErr("invalid threads value: {s}", .{v});
        } else if (std.mem.eql(u8, tok, "--max-memory")) {
            const v = iter.next() orelse return repackArgErr("--max-memory requires a value", .{});
            max_memory = zpq.core.system.parseSizeString(v) catch return repackArgErr("invalid max-memory: {s}", .{v});
        } else if (std.mem.eql(u8, tok, "--fsync") or std.mem.eql(u8, tok, "--no-fsync")) {
            fsync = tok[2] == 'f';
        } else if (tok.len > 0 and tok[0] == '-' or in_path != null) {
            const what = if (tok.len > 0 and tok[0] == '-') "unrecognized option" else "takes one input file";
            return repackArgErr("{s}; see `zpq repack --help`", .{what});
        } else in_path = tok;
    }
    const input = in_path orelse return repackArgErr("missing <input.parquet>; see `zpq repack --help`", .{});
    const output = out_path orelse return repackArgErr("missing -o <output.parquet>; see `zpq repack --help`", .{});
    if (std.mem.eql(u8, output, "-")) return repackArgErr("-o must name a file or URL, not stdout", .{});
    try checkOutputUrl(output, diag);
    if (zpq.output_publication.sameLocalTarget(input, output)) return error.InputOutputSame;
    const env = init.minimal.environ;
    if (zpq.core.remote_url.isRemoteUrl(output))
        try zpq.engine.output_remote.checkNotInput(gpa, env, output, &.{input});
    const check = inspect_mod.checkRepack(arena, env, input) catch |err| {
        Diag.setInput(diag, input, err);
        return err;
    };
    if (check.blocked) |why| return repackArgErr("{s}: {s}", .{ zpq.core.remote_url.stripQuery(input), why });
    var transport: zpq.engine.Transport = .{ .gpa = gpa, .io = init.io, .env = env, .input_format = .parquet };
    defer transport.deinit();
    var out: @import("query.zig").Outcome = .{};
    try @import("query.zig").run(gpa, init.io, .{
        .flags = .{ .inputs = &.{input}, .pieces = &.{.{ .path = input }} },
        .output = output,
        .format = .parquet,
        .codec = codec_opt,
        .parquet_version = .v1,
        .row_group = .{ .bytes = inspect_mod.repack_row_group_bytes },
        .fsync = fsync,
        .scan_all = true,
        .repack = true,
        .outcome = &out,
        .workers = if (workers > 0) workers else zpq.core.system.discoverAvailableParallelism(env),
        .memory = max_memory,
        .explain = false,
        .summary = false,
    }, &transport, diag);
    var ws: Stdout = .{};
    try ws.print("Wrote {s}: ", .{zpq.core.remote_url.stripQuery(output)});
    try writeFacts(&ws, out.rows, out.bytes_out, out.row_groups);
    try ws.print(" · {s}\n", .{codecLabel(out.codec)});
    if (check.loses) |note| try ws.print("{s}\n", .{note});
    try ws.flush();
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
    try bloom.bloom_filters.append(gpa, try zpq.engine.parquet.BloomSpec.parse("k"));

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

test "what an engine refuses or can't do exits with 2 before a query runs, and with 1 once it does" {
    for ([_]anyerror{
        error.UnsupportedQuery,       error.UnsupportedColumn,
        error.UnsupportedStep,        error.InputOutputSame,
        error.OutputNotRegular,       error.JoinKeyType,
        error.JoinKeyTypeMismatch,    error.UnsupportedJoin,
        error.UnsupportedAggregate,   error.SetOperationColumns,
        error.SetOperationTypes,      error.WindowDefaultType,
        error.WindowTimestampDefault, error.BadS3Url,
        error.CsvRemoteInput,         error.ArrowLogicalTypeNotSupported,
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
    try @import("query.zig").writeOutputName(&aw.writer, sas_url);
    try std.testing.expectEqualStrings("\"" ++ clean_url ++ "\"", aw.written());
    try std.testing.expectEqual(@as(u8, 2), queryExitCode(error.DamagedAzureSas, false));

    // All five damaged az:// SAS forms are stripped in --summary=json and quoted SQL diagnostics
    // (each output asserts the clean prefix IS present, so turning off hiding would leak `marker` and fail).
    const az_clean = "az://ctr/f.parquet";
    const damaged_az_urls = [_][]const u8{
        az_clean ++ "?sv=2023-11-03/bad&sig=" ++ marker,
        az_clean ++ "?sv=2023-11-03&sig=" ++ marker ++ "&",
        az_clean ++ "?sv=2023-11-03&&sig=" ++ marker,
        az_clean ++ "?sv=2023-11-03&sp=&sig=" ++ marker,
        az_clean ++ "?sig=" ++ marker,
    };
    for (damaged_az_urls) |bad_az| {
        var sum_aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer sum_aw.deinit();
        try @import("query.zig").writeOutputName(&sum_aw.writer, bad_az);
        try std.testing.expectEqualStrings("\"" ++ az_clean ++ "\"", sum_aw.written());
    }

    // SQL syntax errors quoting a signed address and unknown-column diagnostics through the CLI's capture hook.
    if (comptime build_options.enable_sql) {
        var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();

        const saved_machine = machine_diagnostics;
        machine_diagnostics = true;
        defer {
            machine_diagnostics = saved_machine;
            said.len = 0;
        }

        var tr_empty: zpq.engine.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = .empty };
        defer tr_empty.deinit();

        const sql_syntax_cases = [_][]const u8{
            try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE", .{sas_url}),
            try std.fmt.allocPrint(a, "SELECT * '{s}'", .{sas_url}),
        };
        for (sql_syntax_cases) |sql_text| {
            said.len = 0;
            var q: zpq.engine.Query = undefined;
            var diag: Diag = .{};
            const err = if (q.init(std.testing.allocator, sql_text, .{ .workers = 1, .admit = .{ .report = said.report() } }, &tr_empty, &diag)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            zpq.frontend.queryError(reporter(), err, &diag);
            const captured = said.text();
            try std.testing.expect(captured.len > 0);
            try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
        }
        for (damaged_az_urls) |bad_az| {
            said.len = 0;
            const sql_text = try std.fmt.allocPrint(a, "SELECT * '{s}'", .{bad_az});
            var q: zpq.engine.Query = undefined;
            var diag: Diag = .{};
            const err = if (q.init(std.testing.allocator, sql_text, .{ .workers = 1, .admit = .{ .report = said.report() } }, &tr_empty, &diag)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            zpq.frontend.queryError(reporter(), err, &diag);
            const captured = said.text();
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
            said.len = 0;
            const sql_text = try std.fmt.allocPrint(a, "SELECT id FROM 'f' WHERE id = 1 '{s}'", .{pc.addr});
            var q: zpq.engine.Query = undefined;
            var diag: Diag = .{};
            const err = if (q.init(std.testing.allocator, sql_text, .{ .workers = 1, .admit = .{ .report = said.report() } }, &tr_empty, &diag)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            zpq.frontend.queryError(reporter(), err, &diag);
            const captured = said.text();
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

            var tr: zpq.engine.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = env };
            defer tr.deinit();

            // Unknown column names the column; a damaged page names the clean blob URL without the SAS.
            const directory = "https://exampleaccount.blob.core.windows.net/ctr/";
            const failures = [_]struct { column: []const u8, input: []const u8, says: []const u8 }{
                .{ .column = "no_such_col", .input = sas_url, .says = "unknown column" },
                .{
                    .column = "id",
                    .input = directory ++ "damaged.parquet?" ++ sas,
                    .says = directory ++ "damaged.parquet",
                },
            };
            for (failures) |failure| {
                said.len = 0;
                const sql_text = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'", .{ failure.column, failure.input });
                var diag: Diag = .{};
                const err: anyerror = blk: {
                    var q: zpq.engine.Query = undefined;
                    q.init(std.testing.allocator, sql_text, .{ .workers = 1, .admit = .{ .report = said.report() } }, &tr, &diag) catch |e| break :blk e;
                    defer q.deinit();
                    var none: std.Io.Writer.Discarding = .init(&.{});
                    var sink = zpq.engine.jsonl.Sink.init(q.schema(), &none.writer, null);
                    _ = q.run(std.testing.allocator, sink.sink()) catch |e| break :blk e;
                    return error.TestUnexpectedResult;
                };
                zpq.frontend.queryError(reporter(), err, &diag);
                const captured = said.text();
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
        "BadMagic",           "NotParquet",           "TooSmall",              "SchemaMismatch",     "InvalidDecimalType",
        "OpenFailed",         "UnsupportedEncoding",  "IntegerNotBigint",      "IntegerNotDouble",   "ExceededMemoryBudget",
        "OutOfMemory",        "Canceled",             "Overflow",              "DuplicatePath",

        // A value, also one that is computed before the query starts because it is constant.
             "DateOutOfRange",
        "DecimalOverflow",    "Unsigned64OutOfRange", "SubqueryRows",          "ListNullElement",    "ListLengthMismatch",
        "InvalidBinaryValue",
        // Checks of the engine's own work, and what its callers turn into another error.
        "ColumnNotRead",        "MissingScalarProducer", "ScalarNotReady",     "UnsupportedPlan",
        "TooMany",            "LimitConflict",        "NullConstant",          "UnexpectedToken",    "Unnameable",
        // Only fan-out ends with these, and its command exits with 1 for every error.
        "CannotSplit",        "NotPrepared",          "UnknownOrderColumn",    "UnexpectedProduct",  "UnexpectedFileRead",
        "BadMetadata",
        // Joins of requests in JSON, which the Lambda and fan-out have. No option of the CLI asks for one.
               "JoinKeyNotFound",      "JoinNotInComposite",    "AlignedJoinKeyType", "AlignedJoinUnordered",
        "AlignedJoinNoKeys",  "InexactSourceVersion",
        // Only a program that fills in the library's own types can cause these.
        "InvalidPlan",           "InvalidBoundPlan",
    };
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var paths: std.ArrayList([]const u8) = .empty;
    try paths.appendSlice(arena.allocator(), &.{
        "src/engine/choose.zig",       "src/engine/query.zig",        "src/frontend.zig",
        "src/core/expr/parser.zig",    "src/core/expr/syntax.zig",    "src/core/expr/parse_admit.zig",
        "src/core/expr/sql_lower.zig", "src/core/expr/sql_names.zig", "src/core/filter/parser.zig",
    });
    // The sources lie beside the tests wherever these are built. A machine that only runs them has none.
    var src = std.Io.Dir.cwd().openDir(io, "src", .{}) catch return error.SkipZigTest;
    defer src.close(io);
    const folder = "src/engine/meaning";
    var dir = try std.Io.Dir.cwd().openDir(io, folder, .{ .iterate = true });
    defer dir.close(io);
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        // Evaluation, which only knows values, has files of its own there.
        const is_source = std.mem.endsWith(u8, entry.name, ".zig") and !std.mem.endsWith(u8, entry.name, "tests.zig") and
            !std.mem.startsWith(u8, entry.name, "eval_");
        if (is_source) try paths.append(arena.allocator(), try std.fs.path.join(arena.allocator(), &.{ folder, entry.name }));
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

    // Every listed name must also be raised somewhere in non-test src/ (outside frontend.zig).
    const Scan = struct {
        fn isSkippedFile(name: []const u8) bool {
            return std.mem.eql(u8, name, "tests.gen.zig") or
                std.mem.endsWith(u8, name, "_tests.zig") or
                std.mem.endsWith(u8, name, "_test.zig") or
                std.mem.startsWith(u8, name, "tests_") or
                std.mem.startsWith(u8, name, "test_") or
                std.mem.startsWith(u8, name, "fake_");
        }
        fn collect(io_: std.Io, a: std.mem.Allocator, rel: []const u8, out_set: *std.StringHashMapUnmanaged(void)) !void {
            var d = try std.Io.Dir.cwd().openDir(io_, rel, .{ .iterate = true });
            defer d.close(io_);
            var it = d.iterate();
            while (try it.next(io_)) |entry| {
                const full = try std.fs.path.join(a, &.{ rel, entry.name });
                if (entry.kind == .directory) {
                    try collect(io_, a, full, out_set);
                    continue;
                }
                if (entry.kind != .file or !std.mem.endsWith(u8, entry.name, ".zig")) continue;
                if (std.mem.eql(u8, full, "src/frontend.zig") or isSkippedFile(entry.name)) continue;
                const text = try std.Io.Dir.cwd().readFileAlloc(io_, full, a, .limited(16 << 20));
                var in_test = false;
                var ls = std.mem.splitScalar(u8, text, '\n');
                while (ls.next()) |line| {
                    if (std.mem.startsWith(u8, line, "test \"") or std.mem.startsWith(u8, line, "test {")) in_test = true;
                    defer if (std.mem.startsWith(u8, line, "}")) {
                        in_test = false;
                    };
                    if (in_test) continue;
                    const code = line[0 .. std.mem.indexOf(u8, line, "//") orelse line.len];
                    for ([_][]const u8{ "return error.", "orelse error.", "else error.", "=> error.", "= error.", ") error." }) |raises| {
                        var from: usize = 0;
                        while (std.mem.indexOfPos(u8, code, from, raises)) |at| {
                            from = at + raises.len;
                            if (raises[0] == '=' and at > 0 and (code[at - 1] == '=' or code[at - 1] == '!')) continue;
                            var end = from;
                            while (end < code.len and (std.ascii.isAlphanumeric(code[end]) or code[end] == '_')) end += 1;
                            if (end > from) try out_set.put(a, code[from..end], {});
                        }
                    }
                }
            }
        }
    };
    var raised: std.StringHashMapUnmanaged(void) = .empty;
    try Scan.collect(io, arena.allocator(), "src", &raised);
    var unraised: usize = 0;
    for (refusals ++ others) |known| {
        if (!raised.contains(known)) {
            unraised += 1;
            std.debug.print("refusals/others lists {s}, but nothing in non-test src/ raises error.{s}\n", .{ known, known });
        }
    }
    try std.testing.expectEqual(0, unraised);
}

test "CLI outlet hides SAS across engine -o, percent-encoded 404, schema, and --summary=json" {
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
    const saved_machine = machine_diagnostics;
    zpq.core.remote_url.test_stderr_sink = StderrCap.write;
    defer {
        zpq.core.remote_url.test_stderr_sink = saved_stderr;
        machine_diagnostics = saved_machine;
        said.len = 0;
    }

    // 1. `zpq query -q "SELECT * FROM 'az://c/p.parquet'" -o "az://c/o.parquet?sv=...&sig=MARKER"`
    {
        var diag: Diag = .{};
        var remote_dst: zpq.engine.output_remote.Target = .{};
        defer remote_dst.deinit();
        try std.testing.expectError(
            error.DamagedAzureSas,
            remote_dst.open(
                gpa,
                std.testing.io,
                .empty,
                "az://c/o.parquet?sv=2024-11-04/bad&sig=" ++ marker,
                .{ .diag = &diag },
            ),
        );
        machine_diagnostics = false;
        StderrCap.len = 0;
        zpq.frontend.queryError(reporter(), error.DamagedAzureSas, &diag);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/o.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);
    }

    // 2. `https://.../c/a.parquet%3Fsv=...&sig=MARKER` decoded and returning 404 hides the signature in stderr and JSON.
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
        var tr: zpq.engine.Transport = .{ .gpa = gpa, .io = std.testing.io, .env = env };
        defer tr.deinit();
        var diag: Diag = .{};
        var q_enc: zpq.engine.Query = undefined;
        const err = if (q_enc.initSource(gpa, .{ .flags = .{ .inputs = &.{enc_url} } }, null, .{ .workers = 1 }, &tr, &diag)) |_|
            return error.TestUnexpectedResult
        else |e|
            e;
        machine_diagnostics = false;
        StderrCap.len = 0;
        zpq.frontend.queryError(reporter(), err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "a.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "404") != null);
        try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);

        machine_diagnostics = true;
        said.len = 0;
        zpq.frontend.queryError(reporter(), err, &diag);
        var json_aw: std.Io.Writer.Allocating = .init(gpa);
        defer json_aw.deinit();
        try emitErrorTo(&json_aw.writer, err);
        try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), "a.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), marker) == null);
    }

    // 3. `zpq schema` with `AZ://`, `wasbs://`, and bare host address, plus `--summary=json` `message`.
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
            said.len = 0;
            var diag: Diag = .{};
            Diag.setInput(&diag, c.path, error.FileNotFound);
            zpq.frontend.queryError(reporter(), error.FileNotFound, &diag);
            var json_aw: std.Io.Writer.Allocating = .init(gpa);
            defer json_aw.deinit();
            try emitErrorTo(&json_aw.writer, error.FileNotFound);
            try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), c.clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, json_aw.written(), marker) == null);
        }
    }

    // 4. `std.log` (`cliLog` -> `remote_url.logFn`), `fanout` InputChanged, and failed write cause preservation.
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
            var tr_empty: zpq.engine.Transport = .{ .gpa = gpa, .io = std.testing.io, .env = .empty };
            defer tr_empty.deinit();
            var q_pct: zpq.engine.Query = undefined;
            var diag_pct: Diag = .{};
            try std.testing.expectError(
                error.SqlParseError,
                q_pct.init(gpa, pct_sql, .{ .workers = 1, .admit = .{} }, &tr_empty, &diag_pct),
            );
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), "az://c/a.parquet") != null);
            try std.testing.expect(std.mem.indexOf(u8, StderrCap.text(), marker) == null);
        }
    }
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

test "ProfileOut checkCollisions rejects literal, ./, absent -o, and resolved glob inputs" {
    const t = std.testing;
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", t.allocator);
    defer t.allocator.free(dir);
    const inp = try std.fs.path.join(t.allocator, &.{ dir, "engine.parquet" });
    defer t.allocator.free(inp);
    const inp_alias = try std.fmt.allocPrint(t.allocator, "{s}/./engine.parquet", .{dir});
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
    defer said.len = 0;

    // b is BYTE_ARRAY without a STRING annotation.
    const select = try std.fmt.allocPrint(t.allocator, "SELECT x FROM '{s}' WHERE b < 5", .{path});
    defer t.allocator.free(select);
    var diag: Diag = .{};
    var query: zpq.engine.Query = undefined;
    try t.expectError(error.TypeMismatch, query.init(t.allocator, select, .{}, null, &diag));
    said.len = 0;
    zpq.frontend.queryError(said.report(), error.TypeMismatch, &diag);
    const expected = try t.allocator.dupe(u8, said.text());
    defer t.allocator.free(expected);
    try t.expect(std.mem.indexOf(u8, expected, "BLOB compared with a number") != null);

    const sql = try std.fmt.allocPrint(t.allocator, "UPDATE '{s}' SET x = 1 WHERE b < 5", .{path});
    defer t.allocator.free(sql);
    var stmt: zpq.engine.update.Statement = undefined;
    try t.expect(try stmt.init(t.allocator, sql, .{}));
    defer stmt.deinit();
    diag = .{};
    try t.expectError(error.TypeMismatch, runUpdate(&stmt, t.io, &.{}, &diag));
    said.len = 0;
    zpq.frontend.queryError(said.report(), error.TypeMismatch, &diag);
    try t.expectEqualStrings(expected, said.text());
}

test "CLI exit codes and --summary=json match S3 equivalents for Azure and gs:// errors" {
    const t = std.testing;
    // Exit codes stay identical to S3's equivalent cases.
    try t.expectEqual(@as(u8, 2), queryExitCode(error.BadS3Url, false));
    try t.expectEqual(@as(u8, 2), queryExitCode(error.BadOutputUrl, false));
    try t.expectEqual(@as(u8, 2), queryExitCode(error.InvalidVectorLiteral, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.NoCredentials, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.DnsFailed, false));
    try t.expectEqual(@as(u8, 1), queryExitCode(error.OpenFailed, false));

    const saved_machine = machine_diagnostics;
    machine_diagnostics = true;
    defer {
        machine_diagnostics = saved_machine;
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
        said.len = 0;
        var diag: Diag = .{};
        Diag.setInput(&diag, case.input, case.cause);
        zpq.frontend.queryError(reporter(), case.err, &diag);
        var buf: std.Io.Writer.Allocating = .init(t.allocator);
        defer buf.deinit();
        try emitErrorTo(&buf.writer, case.err);
        const json = buf.written();
        try t.expect(std.mem.indexOf(u8, json, case.need) != null);
        try t.expect(std.mem.indexOf(u8, json, case.forbid) == null);
        try t.expect(std.mem.indexOf(u8, json, "zpq query:") == null);
    }
}

test "CLI inspect, schema, summary, and profile accept slash in Azure SAS sig without leaking pieces" {
    const t = std.testing;
    const gpa = t.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try zpq.local_fs.readFile(a, "ci/fixtures/parquet/nullable_mix.parquet");
    var fake: zpq.io.fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .sas;
    try fake.putBlob("ctr", "dir/one.parquet", pq, "\"etag-1\"");
    try fake.putBlob("ctr", "dir/two.parquet", pq, "\"etag-2\"");

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
    const env = zpq.core.system.testEnv(&lines);

    const sigs = [_][]const u8{
        "Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=",
        "Hd4/vTnYq/Wm9RzKc/Pf6LsXb/Gj2QtNe8/UwBoZaVE=",
        "/Zp5RxCvLm7TqWnYd3KsHfBg8JtPzUeNoAwXiQr6MbE=",
        "Vb3NkTz//Rq8WxYmLd5PsCf/HgJt7UeZoAaQwKi2M/E=",
        "T9+kVz/Wq2%2BRmXp%2FYd7LnCs5/HfGbJt8+UeZoAwQi1E=",
    };
    const bases = [_][]const u8{
        "https://testacct.blob.core.windows.net/ctr/dir/one.parquet",
        "az://ctr/dir/one.parquet",
        "abfss://ctr@testacct.dfs.core.windows.net/dir/one.parquet",
    };

    for (sigs) |sig| {
        const sas = try std.fmt.allocPrint(a, "sv=2023-11-03&sp=rl&sig={s}", .{sig});
        fake.expected_sas = sas;

        for (bases) |base| {
            const url = try std.fmt.allocPrint(a, "{s}?{s}", .{ base, sas });

            // `zpq inspect` single file
            const rep = try @import("inspect.zig").inspect(a, env, url, false);
            try t.expectEqualStrings(base, rep.path);
            try t.expectEqual(@as(i64, 6), rep.rows);
            const rep_json = try std.json.Stringify.valueAlloc(a, rep, .{});
            try t.expect(std.mem.indexOf(u8, rep_json, base) != null);

            // `--summary=json` output name
            var sum_aw: std.Io.Writer.Allocating = .init(gpa);
            defer sum_aw.deinit();
            try @import("query.zig").writeOutputName(&sum_aw.writer, url);
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "\"{s}\"", .{base}), sum_aw.written());

            // `--profile` trace metadata redacts SQL containing slash-in-sig URL.
            const prof = try zpq.profile.Profiler.create(gpa, .{}, .{
                .query = try std.fmt.allocPrint(a, "zpq query -q 'SELECT * FROM ''{s}'''", .{url}),
            });
            defer prof.destroy();
            prof.finish();
            var tr_aw: std.Io.Writer.Allocating = .init(gpa);
            defer tr_aw.deinit();
            try prof.writeTrace(gpa, &tr_aw.writer);
            try t.expect(std.mem.indexOf(u8, tr_aw.written(), base) != null);

            var pieces = std.mem.splitScalar(u8, sig, '/');
            while (pieces.next()) |piece| {
                if (piece.len < 3) continue;
                try t.expect(std.mem.indexOf(u8, rep_json, piece) == null);
                try t.expect(std.mem.indexOf(u8, sum_aw.written(), piece) == null);
                try t.expect(std.mem.indexOf(u8, tr_aw.written(), piece) == null);
            }
        }

        // `zpq inspect` glob expansion (unified engine glob path) + inspect on each matched URL.
        var transport: zpq.engine.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
        defer transport.deinit();
        const gurl = try std.fmt.allocPrint(
            a,
            "https://testacct.blob.core.windows.net/ctr/dir/*.parquet?{s}",
            .{sas},
        );
        const expanded = try expandInspectArg(&transport, a, gurl, .{});
        try t.expectEqual(@as(usize, 2), expanded.len);
        for (expanded) |matched| {
            const rep = try @import("inspect.zig").inspect(a, env, matched, false);
            try t.expectEqual(@as(i64, 6), rep.rows);
            var pieces = std.mem.splitScalar(u8, sig, '/');
            while (pieces.next()) |piece| {
                if (piece.len < 3) continue;
                try t.expect(std.mem.indexOf(u8, rep.path, piece) == null);
            }
        }
    }
}

test "zpq inspect remote globs use pooled engine path and report zpq inspect errors without zpq query" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var fake_s3: zpq.io.fake_s3.FakeS3 = undefined;
    try fake_s3.start(t.allocator);
    defer fake_s3.deinit();
    try fake_s3.serveBytes("dir/a.parquet", "x");
    try fake_s3.serveBytes("dir/b.parquet", "x");
    const s3_ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake_s3.port}, 0);
    const s3_lines = [_:null]?[*:0]const u8{ s3_ep, "AWS_REGION=us-east-1", "AWS_ACCESS_KEY_ID=ak", "AWS_SECRET_ACCESS_KEY=sk" };
    // Without a key it would ask the machine's own cloud for a token.
    const az_acct = [_:null]?[*:0]const u8{ "AZURE_STORAGE_ACCOUNT=acct", "AZURE_IMDS_ENDPOINT=http://127.0.0.1:1/imds" };
    var s3_tr: zpq.engine.Transport = .{ .gpa = t.allocator, .io = t.io, .env = zpq.core.system.testEnv(&s3_lines) };
    defer s3_tr.deinit();
    var empty_tr: zpq.engine.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    defer empty_tr.deinit();

    const got = try expandInspectArg(&s3_tr, a, "s3://bkt/dir/*.parquet", .{});
    try t.expectEqual(@as(usize, 2), got.len);
    try t.expectEqualStrings("s3://bkt/dir/a.parquet", got[0]);
    try t.expectEqualStrings("s3://bkt/dir/b.parquet", got[1]);

    const lists_before = fake_s3.lists;
    const Case = struct { tr: *zpq.engine.Transport, arg: []const u8, err: anyerror, want: []const u8 };
    for ([_]Case{
        .{ .tr = &s3_tr, .arg = "s3://bkt/dir/none*.parquet", .err = error.BadArgs, .want = "zpq inspect: no matches for s3://bkt/dir/none*.parquet" },
        .{ .tr = &s3_tr, .arg = "s3://bkt/dir/p**.parquet", .err = error.BadArgs, .want = "zpq inspect: unsupported glob pattern s3://bkt/dir/p**.parquet" },
        .{ .tr = &s3_tr, .arg = "s3://bkt/d*/a*.parquet", .err = error.BadArgs, .want = "zpq inspect: unsupported glob pattern s3://bkt/d*/a*.parquet" },
        .{ .tr = &empty_tr, .arg = "s3://bkt/dir/*.parquet", .err = error.InspectionFailed, .want = "zpq inspect: s3://bkt/dir/*.parquet:" },
        .{ .tr = &empty_tr, .arg = "az://ctr/dir/p**.parquet", .err = error.BadArgs, .want = "zpq inspect: unsupported glob pattern az://ctr/dir/p**.parquet" },
        .{ .tr = &empty_tr, .arg = "d/p**.parquet", .err = error.BadArgs, .want = "zpq inspect: unsupported glob pattern d/p**.parquet" },
    }) |c| {
        var captured: zpq.frontend.Said = .{};
        try t.expectError(c.err, expandInspectArg(c.tr, a, c.arg, captured.report()));
        try t.expect(std.mem.indexOf(u8, captured.text(), c.want) != null);
        try t.expect(std.mem.indexOf(u8, captured.text(), "zpq query:") == null);
    }
    var az_tr: zpq.engine.Transport = .{ .gpa = t.allocator, .io = t.io, .env = zpq.core.system.testEnv(&az_acct) };
    defer az_tr.deinit();
    for ([_]Case{
        .{ .tr = &az_tr, .arg = "az://ctr/dir/*.parquet", .err = error.InspectionFailed, .want = "AZURE_STORAGE_KEY" },
        .{ .tr = &az_tr, .arg = "https://acct.blob.core.windows.net/ctr/dir/*.parquet?sv=2023-11-03&sig=a b", .err = error.InspectionFailed, .want = "SAS in the URL is damaged" },
    }) |c| {
        var captured: zpq.frontend.Said = .{};
        try t.expectError(c.err, expandInspectArg(c.tr, a, c.arg, captured.report()));
        try t.expect(std.mem.indexOf(u8, captured.text(), c.want) != null);
        try t.expect(std.mem.indexOf(u8, captured.text(), "zpq query:") == null);
    }
    // Only the valid single-star miss (`none*.parquet`) queried S3; refused patterns sent zero LIST requests.
    try t.expectEqual(lists_before + 1, fake_s3.lists);

    // S3 Express directory bucket: `dir/p*.parquet` and top-level `d*` list by folder prefix and sort keys.
    var fake_exp: zpq.io.fake_s3.FakeS3 = undefined;
    try fake_exp.start(t.allocator);
    defer fake_exp.deinit();
    fake_exp.require_session = true;
    for ([_][]const u8{ "dir/p2.parquet", "dir/q1.parquet", "dir/p1.parquet", "d2.parquet", "d1.parquet" }) |k|
        try fake_exp.serveBytes(k, "x");
    const exp_ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake_exp.port}, 0);
    const exp_lines = [_:null]?[*:0]const u8{ exp_ep, "AWS_REGION=us-west-2", "AWS_ACCESS_KEY_ID=ak", "AWS_SECRET_ACCESS_KEY=sk" };
    var exp_tr: zpq.engine.Transport = .{ .gpa = t.allocator, .io = t.io, .env = zpq.core.system.testEnv(&exp_lines) };
    defer exp_tr.deinit();

    const exp_dir = try expandInspectArg(&exp_tr, a, "s3://test--usw2-az1--x-s3/dir/p*.parquet", .{});
    try t.expectEqual(@as(usize, 2), exp_dir.len);
    try t.expectEqualStrings("s3://test--usw2-az1--x-s3/dir/p1.parquet", exp_dir[0]);
    try t.expectEqualStrings("s3://test--usw2-az1--x-s3/dir/p2.parquet", exp_dir[1]);

    const exp_top = try expandInspectArg(&exp_tr, a, "s3://test--usw2-az1--x-s3/d*", .{});
    try t.expectEqual(@as(usize, 2), exp_top.len);
    try t.expectEqualStrings("s3://test--usw2-az1--x-s3/d1.parquet", exp_top[0]);
    try t.expectEqualStrings("s3://test--usw2-az1--x-s3/d2.parquet", exp_top[1]);
}

test "profiling leaves query memory unbudgeted and preserves explicit overrides" {
    const env = std.process.Environ.empty;
    const plain = engineSetup(&.{}, env);
    try std.testing.expectEqual(@as(?usize, null), plain.memory);
    try std.testing.expect(plain.meta == null);
    for ([_]ProfileOut{ .{ .summary = .text }, .{ .trace_path = "trace.json" } }) |po| {
        const prof = engineSetup(&.{ .profile_out = po }, env);
        try std.testing.expectEqual(@as(?usize, null), prof.memory);
        try std.testing.expectEqual(plain.workers, prof.workers);
        try std.testing.expect(prof.meta.?.machine.memory > 0);
        try std.testing.expect(prof.meta.?.machine.memory_reason != .explicit);
    }
    const explicit = engineSetup(&.{
        .parallelism = 3,
        .max_memory = 128 << 20,
        .profile_out = .{ .summary = .text },
    }, env);
    try std.testing.expectEqual(@as(usize, 3), explicit.workers);
    try std.testing.expectEqual(@as(?usize, 128 << 20), explicit.memory);
    try std.testing.expectEqual(zpq.core.system.WorkerReason.explicit, explicit.meta.?.machine.worker_reason);
    try std.testing.expectEqual(zpq.core.system.MemoryReason.explicit, explicit.meta.?.machine.memory_reason);
}

fn writeInfo(w: *std.Io.Writer, env: std.process.Environ) !void {
    const info = @import("cli_version");
    const target = @import("builtin").target;
    const rev = info.revision[0..@min(info.revision.len, 9)];
    const cpu_name = if (std.mem.indexOfAny(u8, info.cpu, "+-")) |sep| info.cpu[0..sep] else info.cpu;
    try w.print("zpq {s} ({s}) {s} {s}-{s}-{s}", .{
        build_options.version,     rev,                     @tagName(@import("builtin").mode),
        @tagName(target.cpu.arch), @tagName(target.os.tag), @tagName(target.abi),
    });
    if (cpu_name.len > 0 and cpu_name.len <= 20) try w.print(" {s}", .{cpu_name});
    if (info.strip) try w.writeAll(" stripped");
    try w.writeByte('\n');
    try zpq.profile_summary.writeSetup(w, zpq.core.system.Machine.discover(env), .{
        .remote_in_flight = zpq.io.s3.inFlight(env),
        .remote_in_flight_env = zpq.core.system.winEnvValue(env, "ZPQ_S3_IN_FLIGHT") != null,
    });
    const tuning_vars = [_][]const u8{
        "ZPQ_S3_WINDOW_KIB", "ZPQ_S3_FOOTER_PROBE",      "ZPQ_S3_PRECONNECT",
        "ZPQ_GZIP_STD",      "ZPQ_ZSTD_SCALAR",          "ZPQ_SHARE_BLOCKS",
        "ZPQ_HW_L2_BYTES",   "ZPQ_MAX_EXPRESSION_DEPTH", "TMPDIR",
    };
    var any_env = false;
    for (tuning_vars) |name| if (zpq.core.system.winEnvValue(env, name)) |val| {
        try w.print("{s}{s}={s}\n", .{ if (!any_env) "env      " else "         ", name, val });
        any_env = true;
    };
    try w.writeAll(
        "\nUse -j N with fewer threads on a shared machine.\n" ++
            "Leave --max-memory unset in a container to follow its limit, or set it to cap\n" ++
            "a query below host RAM. Run a query with --profile-summary to see actual usage.\n",
    );
}

test "zpq info prints version, shared setup lines, safe env vars and tuning hints" {
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    const lines_env = [_:null]?[*:0]const u8{
        "ZPQ_S3_IN_FLIGHT=16",
        "ZPQ_GZIP_STD=1",
        "AWS_SECRET_ACCESS_KEY=sk",
    };
    try writeInfo(&aw.writer, zpq.core.system.testEnv(&lines_env));
    const text = aw.written();
    try std.testing.expect(std.mem.startsWith(u8, text, "zpq "));
    try std.testing.expect(std.mem.indexOf(u8, text, "\nmachine  ") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "\nworkers  ") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "\nmemory   ") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "\nremote   up to 16 requests at once, set with ZPQ_S3_IN_FLIGHT\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "\nenv      ZPQ_GZIP_STD=1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "AWS_SECRET") == null);
    try std.testing.expect(std.mem.indexOf(u8, text, "--profile-summary") != null);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        errdefer std.debug.print("line ({d} cols): {s}\n", .{ line.len, line });
        try std.testing.expect(line.len <= 80);
    }
}

test "writeFacts formats file sizes in decimal KB, MB, and GB" {
    const cases = [_]struct { rows: u64, bytes: u64, groups: usize, want: []const u8 }{
        .{ .rows = 1, .bytes = 999, .groups = 1, .want = "1 row · 999 B · 1 row group" },
        .{ .rows = 10, .bytes = 1_000, .groups = 2, .want = "10 rows · 1.0 KB · 2 row groups" },
        .{ .rows = 10, .bytes = 1_500, .groups = 1, .want = "10 rows · 1.5 KB · 1 row group" },
        .{ .rows = 10, .bytes = 1_000_000, .groups = 1, .want = "10 rows · 1.0 MB · 1 row group" },
        .{ .rows = 10, .bytes = 10_000_000, .groups = 1, .want = "10 rows · 10 MB · 1 row group" },
        .{ .rows = 90_432, .bytes = 129_307_434, .groups = 1, .want = "90,432 rows · 129 MB · 1 row group" },
        .{ .rows = 10, .bytes = 1_000_000_000, .groups = 4, .want = "10 rows · 1.0 GB · 4 row groups" },
        .{ .rows = 10, .bytes = 2_500_000_000, .groups = 4, .want = "10 rows · 2.5 GB · 4 row groups" },
    };
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    for (cases) |c| {
        aw.clearRetainingCapacity();
        try writeFacts(&aw.writer, c.rows, c.bytes, c.groups);
        try std.testing.expectEqualStrings(c.want, aw.written());
    }
    try std.testing.expectEqualStrings("Snappy", codecLabel(.SNAPPY));
    try std.testing.expectEqualStrings("Zstd", codecLabel(.ZSTD));
    try std.testing.expectEqualStrings("gzip", codecLabel(.GZIP));
    try std.testing.expectEqualStrings("LZ4", codecLabel(.LZ4_RAW));
    try std.testing.expectEqualStrings("uncompressed", codecLabel(.UNCOMPRESSED));
}

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}
