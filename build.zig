const std = @import("std");
const zon = @import("build.zig.zon");

/// zpq build system.
///
/// Produces two binaries from one source tree:
///   - `zpq`        : CLI binary. Includes the SQL frontend unless
///                    `-Dsql=false`.
///   - `zpq-lambda` : Lambda bootstrap binary. Includes the SQL frontend
///                    unless `-Dsql=false`.
///
/// Both run the same engine (src/zpq.zig): blocking sockets over BoringSSL
/// for S3 and `std.Io` for concurrency, with no event-loop library. Each
/// binary compiles its own instance of that module so its `build_options`
/// (`enable_sql`, `version`) resolve at comptime.
pub fn build(b: *std.Build) void {
    const builtin = @import("builtin");
    if (builtin.zig_version.major != 0 or builtin.zig_version.minor != 17 or builtin.zig_version.patch < 1 or builtin.zig_version.pre != null) {
        @compileError(std.fmt.comptimePrint("Unsupported Zig version: {}. zpq requires a Zig 0.17 release, 0.17.1 or later (CI and releases build with 0.17.1).", .{builtin.zig_version}));
    }

    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // "Build the binary you want." The SQL frontend (liteparser's grammar and
    // tokenizer) is on by default for the CLI and Lambda and off with
    // `-Dsql=false`. libzpq always includes it.
    const sql = b.option(bool, "sql", "Compile the SQL frontend into the CLI and Lambda (default true; libzpq always includes it)") orelse true;

    // BoringSSL comes prebuilt: from vendor/boring_tls/prebuilt/<arch>-<os>/
    // when present, else downloaded and sha256-checked by a build step.
    // `-Dfetch-prebuilt=false` turns a missing local copy into an error.
    const fetch_prebuilt = b.option(bool, "fetch-prebuilt", "Download pinned BoringSSL prebuilts that vendor/boring_tls/prebuilt lacks (default true)") orelse true;

    // Profiling (`zpq query --profile`, the Lambda's `"profile"`) costs one branch per span site when not asked for;
    // `-Dprofile=false` compiles the span sites out entirely.
    const profile = b.option(bool, "profile", "Compile in query profiling (--profile; default true)") orelse true;

    // The expression program's parity check (src/core/expr/program_check.zig) is test machinery: 880 lines of reference
    // walks and fault injection. `zig build check` and the unit tests compile it in; a release build leaves it out.
    const expr_parity = b.option(bool, "expr-parity", "Compile in the expression program's parity check (default false; the check tiers and unit tests always do)") orelse false;

    // Test machinery too: ZPQ_ENGINE in the environment says which engine runs a query (src/frontend/route.zig).
    const engine_switch = b.option(bool, "engine-switch", "Let ZPQ_ENGINE=spine or today choose the engine (default false; the check tiers and unit tests always do)") orelse false;

    // Test machinery too: the SQL parser's freed memory becomes unreadable, so a slice that outlived its parse faults at
    // its first use in every build (vendor/liteparser/zpq/guard_alloc.c).
    const parser_guard = b.option(bool, "parser-guard", "Make the SQL parser's freed memory unreadable (default false; the check tiers' tests always do; Linux and macOS)") orelse false;
    if (parser_guard and !canGuardParser(target)) {
        std.log.err("-Dparser-guard needs mmap: not on {s}", .{@tagName(target.result.os.tag)});
        std.process.exit(1);
    }

    // Release artifacts ship stripped (tools/package_release.py, the release smoke and serverless/aws.sh
    // pass `-Dstrip=true`): debug info carries the builder's absolute paths into public binaries and makes their bytes
    // depend on where they were built. Off by default so local builds keep the symbols profilers and stack traces use.
    const strip_override = b.option(bool, "strip", "Strip zpq, zpq-lambda and optimized commit/full-tier artifacts (defaults to true for commit and full tiers)");
    const strip = strip_override orelse false;

    // A release candidate carries its tag in every version string (`--version`, `created_by`, profiles) so its output
    // is never mistaken for the final release's; tools/package_release.py derives it from the release tag.
    const prerelease = b.option([]const u8, "prerelease", "Prerelease identifier appended to the version (e.g. rc2)");
    const version = if (prerelease) |pre| blk: {
        if (!validPrerelease(pre)) {
            std.log.err("-Dprerelease={s}: want dot-separated [0-9A-Za-z-] identifiers (SemVer), e.g. rc2", .{pre});
            std.process.exit(1);
        }
        break :blk b.fmt("{s}-{s}", .{ zon.version, pre });
    } else zon.version;

    const test_filters = b.option(
        []const []const u8,
        "test-filter",
        "Build only the unit tests whose names contain this text",
    ) orelse &.{};
    const test_parts = b.option(
        u32,
        "test-parts",
        "Share the tests of test-core among so many processes, run side by side (default 1)",
    ) orelse 1;
    if (test_parts == 0) {
        std.log.err("-Dtest-parts=0: want at least 1", .{});
        std.process.exit(1);
    }
    const cfg: Config = .{
        .target = target,
        .test_parts = test_parts,
        .fetch_prebuilt = fetch_prebuilt,
        .cli_boringssl_from_source = b.option(
            bool,
            "cli-boringssl-from-source",
            "Use source-built BoringSSL for the CLI's incremental linker",
        ) orelse false,
        .profile = profile,
        .version = version,
        .sql = sql,
        .strip = strip,
        .expr_parity = expr_parity,
        .engine_switch = engine_switch,
        .parser_guard = parser_guard,
        .revision = b.option([]const u8, "revision", "Revision recorded in the artifact manifest") orelse
            @import("tools/build_revision.zig").current(b),
        .test_filters = test_filters,
        .duckdb = b.option([]const u8, "duckdb", "DuckDB 2.0 CLI (the oracle)") orelse
            b.fmt("{s}/.cache/zpq-duckdb2/bin-2.0.1/duckdb", .{b.graph.environ_map.get("HOME") orelse ""}),
        .lambda_layout = if (b.option([]const u8, "lambda-layout", "Linker script ordering zpq-lambda's code (default src/lambda/layout.ld)")) |p|
            .{ .cwd_relative = p }
        else
            b.path("src/lambda/layout.ld"),
    };
    if (target.result.os.tag == .wasi) {
        generateTestRoots(b);
        addWasm(b, target, optimize);
        return;
    }
    generateTestRoots(b);
    const a = artifacts(b, cfg, optimize);

    b.installArtifact(a.cli);
    b.step("cli", "Build the CLI binary (zpq)").dependOn(&b.addInstallArtifact(a.cli, .{}).step);
    if (target.result.os.tag != .windows) b.installArtifact(a.lambda);
    b.step("lambda", "Build the Lambda binary (zpq-lambda)").dependOn(&b.addInstallArtifact(a.lambda, .{}).step);

    // A shared library carrying everything it links, and a static archive of zpq's own objects (a static link adds
    // the codec and BoringSSL archives; see docs/libzpq.md). Opt-in: `zig build libzpq`.
    const libzpq_step = b.step("libzpq", "Build libzpq (shared and static) and install include/zpq.h");
    const shared = b.addInstallArtifact(a.libzpq_shared, .{});
    b.step("libzpq-shared", "Install the shared library alone").dependOn(&shared.step);
    libzpq_step.dependOn(&shared.step);
    libzpq_step.dependOn(&b.addInstallArtifact(a.libzpq_static, .{}).step);
    libzpq_step.dependOn(&b.addInstallFile(b.path("include/zpq.h"), "include/zpq.h").step);

    // The correctness runner alone; `zig build check -Dtier=...` builds and runs a whole tier (addTiers).
    // A check build carries the expression program's parity check whatever `-Dexpr-parity` says of the release.
    var check_cfg = cfg;
    check_cfg.expr_parity = true;
    check_cfg.engine_switch = true;
    const checking = artifacts(b, check_cfg, optimize);
    b.step("check-runner", "Build the correctness runner (zpq-check)").dependOn(&b.addInstallArtifact(checking.check, .{}).step);
    b.step("check-test", "Run the correctness runner's own tests").dependOn(&b.addRunArtifact(checking.check_tests).step);

    // ----- Public library module -----
    // Lets downstream projects consume the engine as a dependency:
    //
    //   .zpq = .{ .url = "...", .hash = "..." }        (build.zig.zon)
    //   const zpq = b.dependency("zpq", .{ .target = t, .optimize = o })
    //       .module("zpq");
    //
    // SQL is always in: the engine behind `spine` takes every query as a parsed statement. The module is the same
    // surface the binaries use, and examples/query.zig is built and tested against it.
    const exported = addCoreModule(b, a.deps, target, optimize, .{ .sql = true, .export_as = "zpq" });
    const example = b.addRunArtifact(b.addExecutable(.{ .name = "zpq-example", .root_module = exampleModule(b, exported, target, optimize) }));
    example.addPassthruArgs();
    b.step("example", "Run examples/query.zig: zig build example -- \"SELECT ...\"").dependOn(&example.step);

    // ----- Tests -----
    b.step("test-fanout", "Run native fanout parity against real Lambda workers").dependOn(&b.addRunArtifact(a.fanout_tests).step);
    b.step("test-cli", "Run CLI inspection tests").dependOn(&b.addRunArtifact(a.cli_tests).step);
    b.step("test-cli-bin", "Install the CLI test executable without running it")
        .dependOn(&b.addInstallArtifact(a.cli_tests, .{ .dest_sub_path = "zpq-cli-test" }).step);
    // The fuzz targets (`test "fuzz: ..."`) live in the core unit tests alone; `zig build fuzz --fuzz[=N]` searches
    // them without the other test binaries, which have none and so no coverage to report.
    b.step("fuzz", "Run the core unit tests built for `--fuzz` (with -Dtest-filter=\"fuzz:\")")
        .dependOn(&b.addRunArtifact(a.fuzz_tests).step);
    // The core unit tests alone, one binary: the loop to keep under `--watch -fincremental` while editing.
    const test_core_step = b.step("test-core", "Run all core unit tests (-Doptimize selects mode; default Debug)");
    if (test_parts > 1) {
        test_core_step.dependOn(runParts(b, a.core_tests, test_parts));
    } else {
        const run_core_tests = b.addRunArtifact(a.core_tests);
        // The fixture files can change without invalidating the test executable.
        run_core_tests.has_side_effects = true;
        test_core_step.dependOn(&run_core_tests.step);
    }
    refuseSteps(b, target, test_core_step);
    const test_step = b.step("test", "Run unit tests");
    for (a.unit_tests) |t| test_step.dependOn(&b.addRunArtifact(t.exe).step);
    // The unit-test executables without running them, to copy to and run on another host. Run them from the repo
    // root (or a bundle mirroring it): fixtures are cwd-relative.
    const test_bin_step = b.step("test-bin", "Install all unit-test executables without running them");
    if (target.result.os.tag != .windows) {
        for (a.unit_tests) |t| test_bin_step.dependOn(&b.addInstallArtifact(t.exe, .{ .dest_sub_path = t.bin }).step);
    } else {
        test_bin_step.dependOn(&b.addInstallArtifact(a.cli_tests, .{ .dest_sub_path = "zpq-cli-test" }).step);
    }
    test_bin_step.dependOn(&b.addInstallArtifact(a.core_tests, .{ .dest_sub_path = "zpq-core-test" }).step);
    // Spawns the built zpq-lambda against an in-process fake runtime API.
    b.step("test-integration", "Run Lambda integration tests").dependOn(&b.addRunArtifact(a.integration_tests).step);
    // The same harness built to drive binaries already shipped (the release smoke): `-Dintegration-runtime=DIR` names
    // the directory holding that release's zpq-lambda and zpq.
    if (b.option([]const u8, "integration-runtime", "Directory of shipped zpq-lambda and zpq for integration-bin")) |dir| {
        const opts = b.addOptions();
        opts.addOption([]const u8, "lambda_bin", b.fmt("{s}/zpq-lambda", .{dir}));
        opts.addOption([]const u8, "cli_bin", b.fmt("{s}/zpq", .{dir}));
        const harness = b.addTest(.{ .root_module = b.createModule(.{
            .root_source_file = b.path("tests/lambda_integration.zig"),
            .target = target,
            .optimize = optimize,
            .strip = strip,
            .imports = &.{
                .{ .name = "integration_opts", .module = opts.createModule() },
                .{ .name = "test_scratch", .module = b.createModule(.{ .root_source_file = srcFile(b, "test_scratch.zig"), .target = target }) },
            },
        }) });
        declareLlvmMemory(harness, optimize, mem_small, false);
        b.step("integration-bin", "Install the Lambda integration harness for shipped binaries (zpq-integration)")
            .dependOn(&b.addInstallArtifact(harness, .{ .dest_sub_path = "zpq-integration" }).step);
    }

    // The SQL parser's generated sources from its grammar (tools/grammar.sh).
    b.step("regen-grammar", "Regenerate vendor/liteparser/parse.c and parse.h from lp_parse.y").dependOn(
        &b.addSystemCommand(&.{ "sh", "tools/grammar.sh", "regen", b.graph.zig_exe }).step,
    );
    b.step("check-grammar", "Fail unless parse.c and parse.h are what lp_parse.y makes").dependOn(
        &b.addSystemCommand(&.{ "sh", "tools/grammar.sh", "check", b.graph.zig_exe }).step,
    );

    addCrossMacos(b, cfg);
    addWasmCompile(b);
    addTiers(b, cfg, strip_override);
}

/// The Macs a release ships for, at the minimum macOS tools/package_release.py builds them with.
const macos_targets = [_][]const u8{ "x86_64-macos.11.0", "aarch64-macos.11.0" };

/// `zig build cross-macos`: type-check, without running or linking, the CLI, the correctness runner and the core tests
/// for each shipped Mac. A std call that exists on Linux alone (a raw `std.os.linux` syscall, say) is a compile error
/// here, on the host that wrote it, rather than in the release build. The commit tier runs it as the `cross-macos`
/// stage. Nothing here asks for an emitted binary, so Zig analyzes the code and skips code generation, which is most of
/// a build's time; the CLI is a second executable over the CLI's module for that reason (`artifacts` emits its own,
/// for the Lambda integration tests).
fn addCrossMacos(b: *std.Build, cfg: Config) void {
    const step = b.step("cross-macos", "Type-check the CLI, zpq-check and the core tests for the shipped Macs (no code generated)");
    for (macos_targets) |triple| {
        var mac = cfg;
        mac.target = b.resolveTargetQuery(std.Target.Query.parse(.{ .arch_os_abi = triple }) catch @panic(triple));
        const a = artifacts(b, mac, .ReleaseSafe);
        // Type-check only (no binary emitted, no LLVM codegen); clear codegen max_rss declarations so low-RAM hosts can run it.
        a.check.step.max_rss = 0;
        a.unit_tests[0].exe.step.max_rss = 0;
        step.dependOn(&b.addExecutable(.{ .name = "zpq", .root_module = a.cli.root_module }).step);
        step.dependOn(&a.check.step);
        step.dependOn(&a.unit_tests[0].exe.step);
    }
}

/// Settings used to assemble an artifact graph at a given optimization mode.
const Config = struct {
    target: std.Build.ResolvedTarget,
    /// So many processes share the tests of `test-core`.
    test_parts: u32,
    fetch_prebuilt: bool,
    cli_boringssl_from_source: bool,
    profile: bool,
    version: []const u8,
    sql: bool,
    strip: bool,
    expr_parity: bool,
    engine_switch: bool,
    parser_guard: bool,
    revision: []const u8,
    test_filters: []const []const u8,
    duckdb: []const u8,
    lambda_layout: std.Build.LazyPath,
    fanout_cli: ?*std.Build.Step.Compile = null,
};

const UnitTest = struct { exe: *std.Build.Step.Compile, bin: []const u8, stage: []const u8 };

/// Everything one optimize mode builds. Steps compile only what they reach, so a tier asking for ReleaseSafe tests
/// and a ReleaseFast CLI builds just those graphs.
const Artifacts = struct {
    deps: CoreDeps,
    cli: *std.Build.Step.Compile,
    lambda: *std.Build.Step.Compile,
    libzpq_shared: *std.Build.Step.Compile,
    libzpq_static: *std.Build.Step.Compile,
    check: *std.Build.Step.Compile,
    check_tests: *std.Build.Step.Compile,
    cli_tests: *std.Build.Step.Compile,
    core_tests: *std.Build.Step.Compile,
    fuzz_tests: *std.Build.Step.Compile,
    unit_tests: []const UnitTest,
    integration_tests: *std.Build.Step.Compile,
    fanout_tests: *std.Build.Step.Compile,
};

fn artifacts(b: *std.Build, cfg: Config, optimize: std.lang.Optimize) Artifacts {
    const target = cfg.target;
    var deps = CoreDeps.init(b, target, optimize, cfg.fetch_prebuilt, false, cfg.parser_guard);
    deps.profile = cfg.profile;
    deps.version = cfg.version;

    var libzpq_deps = CoreDeps.init(b, target, optimize, cfg.fetch_prebuilt, true, cfg.parser_guard);
    libzpq_deps.profile = cfg.profile;
    libzpq_deps.version = cfg.version;

    // The incremental linker needs unique archive members, which the source build provides.
    var cli_deps = deps;
    if (cfg.cli_boringssl_from_source) cli_deps.boring_tls = libzpq_deps.boring_tls;
    const cli_zpq = addBinaryModules(b, cli_deps, target, optimize, .cli, cfg.sql, cfg.strip, cfg.expr_parity, cfg.engine_switch, cfg.revision);
    cli_zpq.root.addImport("arrow_data", b.createModule(.{ .root_source_file = srcFile(b, "libzpq/arrow.zig"), .imports = &.{.{ .name = "zpq", .module = cli_zpq.zpq }} }));
    const cli_version = b.addOptions();
    cli_version.addOption([]const u8, "revision", cfg.revision);
    const cpu_query = std.Target.Query.fromTarget(&target.result);
    cli_version.addOption([]const u8, "cpu", cpu_query.serializeCpuAlloc(b.allocator) catch @panic("OOM"));
    cli_version.addOption(bool, "strip", cfg.strip);
    cli_zpq.root.addImport("cli_version", cli_version.createModule());
    const cli = b.addExecutable(.{ .name = "zpq", .root_module = cli_zpq.root });
    addCpuStart(b, cli, target);
    alignText(b, cli, target, optimize);
    declareLlvmMemory(cli, optimize, mem_cli, false);

    // The correctness runner: JSON cases, in-process zpq, the DuckDB CLI as the oracle.
    const check_module = b.createModule(.{
        .root_source_file = b.path("tools/check/main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = cfg.strip,
        .link_libc = true,
        .imports = &.{.{ .name = "zpq", .module = cli_zpq.zpq }},
    });
    const check = b.addExecutable(.{ .name = "zpq-check", .root_module = check_module });
    declareLlvmMemory(check, optimize, mem_check, false);

    const lambda_zpq = addBinaryModules(b, deps, target, optimize, .lambda, cfg.sql, cfg.strip, cfg.expr_parity, cfg.engine_switch, cfg.revision);
    const lambda = b.addExecutable(.{ .name = "zpq-lambda", .root_module = lambda_zpq.root });
    addCpuStart(b, lambda, target);
    declareLlvmMemory(lambda, optimize, mem_lambda, false);
    // On Lambda the first touch of each 128 KiB of the binary is a read (docs/lambda_capabilities.md): the code a cold
    // start runs goes first, in the order it runs (src/lambda/layout.ld, made by tools/lambda/layout.sh).
    if (target.result.os.tag == .linux) {
        lambda.link_function_sections = true;
        lambda.setLinkerScript(cfg.lambda_layout);
    }

    // libzpq: the JSON handler behind a C ABI (include/zpq.h).
    const libzpq_core = addCoreModule(b, libzpq_deps, target, optimize, .{ .sql = true, .expr_parity = cfg.expr_parity, .engine_switch = cfg.engine_switch, .revision = cfg.revision });
    const libzpq_mod = b.createModule(.{
        .root_source_file = srcFile(b, "libzpq/libzpq.zig"),
        .target = target,
        .optimize = optimize,
        .strip = cfg.strip,
        .omit_frame_pointer = false,
        .link_libc = true,
        .pic = true,
        .imports = &.{
            .{ .name = "zpq", .module = libzpq_core.zpq },
            .{ .name = "service", .module = serviceModule(b, target, optimize, libzpq_core.zpq) },
        },
    });
    var libs: [2]*std.Build.Step.Compile = undefined;
    for ([_]std.lang.LinkMode{ .dynamic, .static }, 0..) |linkage, i| {
        const lib = b.addLibrary(.{ .name = "zpq", .linkage = linkage, .root_module = libzpq_mod });
        const elf_dynamic = linkage == .dynamic and target.result.ofmt == .elf;
        if (elf_dynamic) {
            lib.setVersionScript(b.path("src/libzpq/libzpq.map"));
            // Zig's own ELF linker ignores version scripts; LLD needs the LLVM backend, which Debug otherwise skips.
            lib.use_llvm = true;
            lib.use_lld = true;
        }
        alignText(b, lib, target, optimize);
        declareLlvmMemory(lib, optimize, if (linkage == .dynamic) mem_libzpq_shared else mem_libzpq_static, elf_dynamic);
        libs[i] = lib;
    }

    // Tests compile the SQL frontend in, as the CLI does, and also root the Lambda's own sources.
    const filters = cfg.test_filters;
    const test_core = addCoreModule(b, deps, target, optimize, .{ .sql = true, .expr_parity = true, .engine_switch = true });
    test_core.zpq.strip = cfg.strip;
    const test_service = serviceModule(b, target, optimize, test_core.zpq);
    test_service.strip = cfg.strip;
    const lambda_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = srcFile(b, "lambda/main.zig"),
            .target = target,
            .optimize = optimize,
            .strip = cfg.strip,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zpq", .module = test_core.zpq },
                .{ .name = "build_options", .module = test_core.build_options },
                .{ .name = "service", .module = test_service },
            },
        }),
        .filters = filters,
    });
    const libzpq_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = srcFile(b, "libzpq/libzpq.zig"),
        .target = target,
        .optimize = optimize,
        .strip = cfg.strip,
        .link_libc = true,
        .imports = &.{
            .{ .name = "zpq", .module = test_core.zpq },
            .{ .name = "service", .module = test_service },
        },
    }), .filters = filters });
    const cli_tests = b.addTest(.{ .root_module = cli_zpq.root, .filters = filters });
    const units_core = b.addTest(.{ .root_module = test_core.zpq, .filters = filters });
    const units_service = b.addTest(.{ .root_module = test_service, .filters = filters });
    const example_tests = b.addTest(.{
        .root_module = exampleModule(b, addCoreModule(b, deps, target, optimize, .{ .sql = true }), target, optimize),
        .filters = filters,
    });
    declareLlvmMemory(example_tests, optimize, mem_units_libzpq, false);
    declareLlvmMemory(units_core, optimize, mem_units_core, false);
    declareLlvmMemory(lambda_tests, optimize, mem_units_lambda, false);
    declareLlvmMemory(cli_tests, optimize, mem_units_cli, false);
    declareLlvmMemory(units_service, optimize, mem_units_service, false);
    declareLlvmMemory(libzpq_tests, optimize, mem_units_libzpq, false);
    const unit_tests = b.allocator.dupe(UnitTest, &.{
        .{ .exe = units_core, .bin = "zpq-test", .stage = "units-core" },
        .{ .exe = lambda_tests, .bin = "zpq-lambda-test", .stage = "units-lambda" },
        .{ .exe = cli_tests, .bin = "zpq-cli-test", .stage = "units-cli" },
        .{ .exe = units_service, .bin = "zpq-service-test", .stage = "units-service" },
        .{ .exe = libzpq_tests, .bin = "zpq-libzpq-test", .stage = "units-libzpq" },
        .{ .exe = example_tests, .bin = "zpq-example-test", .stage = "units-example" },
    }) catch @panic("OOM");

    // The core unit tests linked against BoringSSL built from source: the pinned prebuilt archives repeat members,
    // which lld tolerates and the self-hosted linker that incremental builds use does not.
    const dev_core = if (target.result.os.tag == .windows) test_core else addCoreModule(b, libzpq_deps, target, optimize, .{ .sql = true, .expr_parity = true, .engine_switch = true });
    dev_core.zpq.strip = cfg.strip;

    // Lambda integration: the built zpq-lambda against an in-process fake runtime API, and the CLI for the S3 paths
    // a Lambda child can't show (in Debug its allocator reports leaks as it exits).
    const integration_opts = b.addOptions();
    integration_opts.addOptionPath("lambda_bin", lambda.getEmittedBin());
    integration_opts.addOptionPath("cli_bin", cli.getEmittedBin());
    const integration_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/lambda_integration.zig"),
            .target = target,
            .optimize = optimize,
            .strip = cfg.strip,
            .imports = &.{
                .{ .name = "integration_opts", .module = integration_opts.createModule() },
                .{ .name = "test_scratch", .module = b.createModule(.{ .root_source_file = srcFile(b, "test_scratch.zig"), .target = target }) },
            },
        }),
        .filters = filters,
    });
    declareLlvmMemory(integration_tests, optimize, mem_small, false);

    const fanout_opts = b.addOptions();
    fanout_opts.addOptionPath("lambda_bin", lambda.getEmittedBin());
    fanout_opts.addOptionPath("cli_bin", (cfg.fanout_cli orelse cli).getEmittedBin());
    fanout_opts.addOption([]const u8, "duckdb", cfg.duckdb);
    const fanout_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/fanout.zig"),
            .target = target,
            .optimize = optimize,
            .strip = cfg.strip,
            .link_libc = true,
            .imports = &.{
                .{ .name = "integration_opts", .module = fanout_opts.createModule() },
                // In-process coordinators must carry the same revision as the real worker processes.
                .{ .name = "zpq", .module = cli_zpq.zpq },
            },
        }),
        .filters = &.{"fanout"},
    });
    declareLlvmMemory(fanout_tests, optimize, mem_fanout, false);
    const core_tests = b.addTest(.{
        .root_module = dev_core.zpq,
        .filters = filters,
        .test_runner = if (cfg.test_parts > 1) .{ .path = b.path("tools/check/test_parts.zig"), .mode = .server } else null,
    });
    declareLlvmMemory(core_tests, optimize, mem_core_tests, false);
    const check_tests = b.addTest(.{ .root_module = check_module });
    declareLlvmMemory(check_tests, optimize, mem_check_tests, false);
    // LLVM-built: the coverage instrumentation the fuzzer reads comes from that backend, not Debug's default.
    const fuzz_tests = b.addTest(.{ .root_module = test_core.zpq, .filters = filters, .use_llvm = true });
    declareLlvmMemory(fuzz_tests, optimize, mem_fuzz_tests, true);
    return .{
        .deps = deps,
        .cli = cli,
        .lambda = lambda,
        .libzpq_shared = libs[0],
        .libzpq_static = libs[1],
        .check = check,
        .check_tests = check_tests,
        .cli_tests = cli_tests,
        .core_tests = core_tests,
        .fuzz_tests = fuzz_tests,
        .unit_tests = unit_tests,
        .integration_tests = integration_tests,
        .fanout_tests = fanout_tests,
    };
}

/// Declares what an optimized build of zpq takes from the host, so Zig's scheduler starts such a compile only while the
/// declared sizes of those running fit the host's memory (`--maxrss`, physical memory by default): on a 16 GB CI runner
/// all four at once peaked past 20 GB and killed the runner. A host with memory to spare still runs them all together.
/// Each declares its cold peak resident set plus a fifth: a compile that exceeds its declaration fails its step, so a
/// declaration at the peak fails builds by chance. The peaks differ by architecture (in GiB, zpq-lambda, zpq-check, zpq
/// in ReleaseSafe or ReleaseFast, the core tests): 5.8, 6.3, 6.7 and 8.6 on x86_64 (the largest of several cold runs, which
/// differ by 3%; the figures of an older toolchain and tree were 4.8, 5.1, 5.2 and 7.0, and the core tests then
/// overshot their declaration), 6.8, 7.5, 7.8 and 11.7 on aarch64, last measured before the x86_64 ones were. They were
/// measured with the host's architecture the target's, so an aarch64 host or target takes the aarch64 figure, and with
/// debug info, which a stripped release build leaves out. In 16 GiB, any two x86_64 compiles run together except one
/// with the core tests, and no three; on a runner that reports 15.6 GiB for its 16 GB, the CLI and zpq-check do not
/// run together either. aarch64 ones run one at a time. Debug builds skip LLVM and take far less, and macOS hosts keep
/// the scheduler's default, so neither declares.
const LlvmMemory = struct { x86_64: f64, aarch64: f64 };
const StepMemory = struct { unstripped: LlvmMemory, stripped: LlvmMemory, debug_aarch64: f64 = 0 };

// Measured cold peaks on Linux (Zig 0.17.1) multiplied by 1.20x headroom (`ceil_0.1 GiB`);
// x86_64 measured (unstripped / stripped):
//   cli:        6.96 unstripped / 3.49 stripped GiB -> 8.4 / 4.2 GiB
//               4.72 GiB stripped, ReleaseSafe, with both query engines -> 5.7 GiB
//               8.42 GiB unstripped, ReleaseFast, with both query engines -> 8.9 GiB (1.06x, so that it still runs under 9 GiB)
//   check:      6.08 unstripped / 3.63 stripped GiB -> 7.3 / 4.4 GiB
//   lambda:     6.18 unstripped / 3.42 stripped GiB -> 7.5 / 4.2 GiB
//               4.42 GiB stripped, ReleaseSafe, with both query engines -> 5.3 GiB
//               8.02 GiB unstripped, ReleaseSafe, with both query engines -> 8.9 GiB (1.11x, so that it still runs under 9 GiB)
//   libzpq:     7.02 unstripped / 3.80 stripped GiB (ReleaseFast, with both query engines) -> 8.5 / 4.6 GiB
//               4.66 GiB stripped, ReleaseSafe, with both query engines -> 5.6 GiB
//   units of the service and of libzpq: 8.86 unstripped GiB, ReleaseSafe, with both query engines -> 10.7 GiB
//   core_tests: 12.99 GiB unstripped, ReleaseSafe, with both query engines -> 13.9 GiB (1.07x, so that it still runs
//               under 14 GiB); 7.75 stripped GiB -> 9.3 GiB
//   fanout:     3.07 unstripped / 1.67 stripped GiB with the coordinator and planner -> 3.7 / 2.1 GiB
// aarch64 stripped and Debug peaks measured on aarch64-linux (23 GB VM, cold `-j1`; unstripped keeps provisional multipliers):
//   cli:        6.98 GiB cold, ReleaseFast on x86_64, with both query engines -> 8.4 GiB stripped
//               11.45 GiB unstripped, ReleaseFast on x86_64, with both query engines -> 13.8 GiB
//   check:      4.90 GiB cold -> 5.9 GiB stripped
//               10.02 GiB unstripped, ReleaseSafe on aarch64 -> 12.1 GiB
//   lambda:     7.07 GiB cold, ReleaseFast on aarch64, with both query engines -> 8.5 GiB stripped
//               13.03 GiB unstripped, ReleaseFast on aarch64 -> 13.8 GiB
//               (1.06x, so that it still runs under 14 GiB and fits 15.57 GiB runners)
//   libzpq:     6.87 GiB cold, ReleaseFast on x86_64, with both query engines -> 8.3 GiB stripped
//   core_tests: 12.94 GiB cold, ReleaseFast, with both query engines -> 15.5 GiB stripped, and no less unstripped
//               10.19 GiB cold, Debug, with both query engines -> 12.3 GiB
//   Debug bin:  6.28 GiB cold (`test-bin` largest LLVM Debug step) -> 7.6 GiB
const mem_cli: StepMemory = .{ .unstripped = .{ .x86_64 = 8.9, .aarch64 = 13.8 }, .stripped = .{ .x86_64 = 5.7, .aarch64 = 8.4 }, .debug_aarch64 = 7.6 };
const mem_check: StepMemory = .{ .unstripped = .{ .x86_64 = 7.3, .aarch64 = 12.1 }, .stripped = .{ .x86_64 = 4.4, .aarch64 = 5.9 }, .debug_aarch64 = 7.6 };
const mem_lambda: StepMemory = .{ .unstripped = .{ .x86_64 = 8.9, .aarch64 = 13.8 }, .stripped = .{ .x86_64 = 5.3, .aarch64 = 8.5 }, .debug_aarch64 = 7.6 };
const mem_libzpq_shared: StepMemory = .{ .unstripped = .{ .x86_64 = 8.5, .aarch64 = 10.0 }, .stripped = .{ .x86_64 = 5.6, .aarch64 = 8.3 }, .debug_aarch64 = 7.6 };
const mem_libzpq_static = mem_libzpq_shared;
const mem_core_tests: StepMemory = .{ .unstripped = .{ .x86_64 = 13.9, .aarch64 = 15.5 }, .stripped = .{ .x86_64 = 9.3, .aarch64 = 15.5 }, .debug_aarch64 = 12.3 };
const mem_fuzz_tests = mem_core_tests;
// The fan-out tests now link the planner. Use the CLI bounds on aarch64 until measured there.
const mem_fanout: StepMemory = .{
    .unstripped = .{ .x86_64 = 3.7, .aarch64 = mem_cli.unstripped.aarch64 },
    .stripped = .{ .x86_64 = 2.1, .aarch64 = mem_cli.stripped.aarch64 },
    .debug_aarch64 = mem_cli.debug_aarch64,
};
const mem_units_core = mem_core_tests;
// Borrowed provisional ReleaseSafe unit-test bounds (used only with -Dunits-optimize=ReleaseSafe).
const mem_units_lambda = mem_lambda;
const mem_units_cli = mem_cli;
const mem_units_service: StepMemory = .{
    .unstripped = .{ .x86_64 = 10.7, .aarch64 = mem_libzpq_shared.unstripped.aarch64 },
    .stripped = mem_libzpq_shared.stripped,
    .debug_aarch64 = mem_libzpq_shared.debug_aarch64,
};
const mem_units_libzpq = mem_units_service;
const mem_check_tests = mem_check;
const mem_small: StepMemory = .{ .unstripped = .{ .x86_64 = 1.0, .aarch64 = 1.3 }, .stripped = .{ .x86_64 = 0.6, .aarch64 = 0.8 }, .debug_aarch64 = 1.3 };

/// For one of eight parts of the core tests; the largest was seen to need 927 MB.
const part_memory = 1200 << 20;

/// Run the tests of `exe` in `n` processes side by side. The step returned fails unless each test ran exactly once.
fn runParts(b: *std.Build, exe: *std.Build.Step.Compile, n: u32) *std.Build.Step {
    const all = std.Build.Step.Run.create(b, "check that every test ran once");
    all.addArtifactArg(exe);
    all.addArg("--all-ran");
    for (0..n) |k| {
        const part = b.addRunArtifact(exe);
        part.setName(b.fmt("run test part {d} of {d}", .{ k + 1, n }));
        part.addArg(b.fmt("--part={d}/{d}", .{ k, n }));
        all.addFileArg(part.addPrefixedOutputFileArg("--ran=", b.fmt("part-{d}.txt", .{k + 1})));
        part.has_side_effects = true; // as for the one process
        part.step.max_rss = part_memory;
    }
    all.has_side_effects = true;
    return &all.step;
}

fn declareLlvmMemory(exe: *std.Build.Step.Compile, optimize: std.lang.Optimize, mem: StepMemory, always_llvm: bool) void {
    if (@import("builtin").os.tag != .linux) return;
    const arm = @import("builtin").cpu.arch.isAarch64() or exe.rootModuleTarget().cpu.arch.isAarch64();
    if (optimize == .debug and !always_llvm) {
        // x86_64 Debug uses the self-hosted backend and skips LLVM; aarch64 Debug uses LLVM (measured 6.28 GiB on test-bin).
        if (!arm or mem.debug_aarch64 == 0) return;
        exe.step.max_rss = @intFromFloat(mem.debug_aarch64 * (1 << 30));
        return;
    }
    const stripped = exe.root_module.strip == true;
    const gib = if (stripped) mem.stripped else mem.unstripped;
    exe.step.max_rss = @intFromFloat((if (arm) gib.aarch64 else gib.x86_64) * (1 << 30));
}

/// `zig build check -Dtier=edit|commit|full [-Dshard=NAME]`: the gates. Each stage runs through `zpq-check stage`,
/// one after another, under its timeout, leaving a log and a receipt in zig-out/receipts; the last step's verdict
/// passes only on a clean receipt for this SHA from every stage the tier names. The tiers build their own artifacts
/// whatever -Doptimize says: a ReleaseSafe runner and core tests, a ReleaseFast CLI, and Debug units in full.
fn addTiers(b: *std.Build, release_cfg: Config, strip_override: ?bool) void {
    // The tiers hold every query to its expression program, so what they build carries the check.
    var cfg = release_cfg;
    cfg.expr_parity = true;
    cfg.engine_switch = true;
    // The tests, the runner that binds every case in process, and the CLI `cpu-parity` runs the cases through read freed
    // parser memory as a fault. The CLI the other stages run is the one that ships, without the guard.
    cfg.parser_guard = canGuardParser(cfg.target);
    const Tier = enum { edit, commit, full };
    const tier = b.option(Tier, "tier", "Gate to run with `check`: edit, commit (default) or full") orelse .commit;
    const shard = b.option([]const u8, "shard", "Run one full-tier shard of tools/check/shards.json");
    const UnitsOptimize = enum { Debug, ReleaseSafe };
    const units_optimize = b.option(UnitsOptimize, "units-optimize", "Mode of the full tier's unit tests (default Debug)") orelse .Debug;
    const home = b.graph.environ_map.get("HOME") orelse "";
    const duckdb = cfg.duckdb;
    const python = b.option([]const u8, "python", "Python with PyArrow (readback, contracts)") orelse
        ".venv/bin/python";
    const oracle_cache = b.option([]const u8, "oracle-cache", "Override the correctness oracle's writable cache directory");
    const case_jobs = b.option(u8, "case-jobs", "Commit-tier cases worker count (1 runs serially)") orelse
        if (cfg.target.result.os.tag == .linux or cfg.target.result.os.tag == .macos) @as(u8, 4) else 1;
    const clickbench = b.option([]const u8, "clickbench", "ClickBench partitions (sub1/, sub16/)") orelse
        b.fmt("{s}/bench/zpq-fair/data/clickbench", .{home});

    // J-D6: strip optimized LLVM binaries in commit and full tiers by default (`-Dstrip=false` or a trace keeps symbols).
    const strip_opt = if (tier == .commit or tier == .full)
        (strip_override orelse true) and b.graph.environ_map.get("ZPQ_EXPR_PARITY_TRACE") == null
    else
        cfg.strip;
    var opt_cfg = cfg;
    opt_cfg.strip = strip_opt;
    opt_cfg.parser_guard = release_cfg.parser_guard;
    const fast = artifacts(b, opt_cfg, .ReleaseFast);
    var safe_cfg = opt_cfg;
    safe_cfg.parser_guard = cfg.parser_guard;
    // The full tier and standalone test-fanout exercise a ReleaseSafe CLI; the commit tier shares fast.cli.
    if (tier == .commit) safe_cfg.fanout_cli = fast.cli;
    const safe = artifacts(b, safe_cfg, .ReleaseSafe);
    const runner = safe.check;
    // Reuse these exact artifacts for answer checks after the tier.
    const check_bins = b.step("check-binaries", "Install the tier's CLI and correctness runner");
    check_bins.dependOn(&b.addInstallArtifact(fast.cli, .{}).step);
    check_bins.dependOn(&b.addInstallArtifact(runner, .{}).step);
    const dir = "zig-out/receipts";
    const parquet_dir = b.graph.environ_map.get("ZPQ_TEST_PARQUET_DIR") orelse "zig-out";
    // The correctness runner's fixtures sit at one fixed path per host, whatever the worktree: the oracle cache keys a
    // fixture by its absolute path, so a fresh worktree hits only when its fixtures are where the last one's were.
    const check_work = b.option([]const u8, "check-work", "Directory for the correctness runner's fixtures (default: one per host under the user cache)") orelse
        b.graph.environ_map.get("ZPQ_CHECK_WORK") orelse
        if (b.graph.environ_map.get("XDG_CACHE_HOME")) |x| b.pathJoin(&.{ x, "zpq-check", "work" }) else b.pathJoin(&.{ b.graph.environ_map.get("HOME") orelse "", ".cache", "zpq-check", "work" });
    const tier_name = @tagName(tier);

    const Stage = struct { name: []const u8, run: *std.Build.Step.Run };
    var stages: std.ArrayList(Stage) = .empty;
    const wanted: ?[]const []const u8 = if (shard) |name| shardStages(b, name) else null;
    const S = struct {
        fn add(bb: *std.Build, list: *std.ArrayList(Stage), want: ?[]const []const u8, exe: *std.Build.Step.Compile, d: []const u8, t: []const u8, name: []const u8, kind: []const u8, timeout: u32) ?*std.Build.Step.Run {
            if (want) |names| {
                for (names) |n| {
                    if (std.mem.eql(u8, n, name)) break;
                } else return null;
            }
            const r = bb.addRunArtifact(exe);
            r.addArgs(&.{ "stage", "--name", name, "--dir", d, "--kind", kind, "--tier", t, "--timeout", bb.fmt("{d}", .{timeout}) });
            r.addArgs(&.{ "--zig", bb.graph.zig_exe });
            r.has_side_effects = true;
            if (list.items.len != 0) r.step.dependOn(&list.items[list.items.len - 1].run.step);
            list.append(bb.allocator, .{ .name = name, .run = r }) catch @panic("OOM");
            return r;
        }
    };
    const add = S.add;

    // The oracle's inputs and the generated fixtures come first: a missing fixture is a skipped test, never allowed.
    if (add(b, &stages, wanted, runner, dir, tier_name, "fixtures", "plain", 1800)) |r| {
        r.addArgs(&.{ "--", "tools/check/fixtures.sh" });
        r.setEnvironmentVariable("PYTHON", python);
    }
    const commit_cases = caseFiles(b, false);
    if (tier != .full) if (add(b, &stages, wanted, runner, dir, tier_name, "test-core", "units", 2400)) |r| {
        r.addArg("--");
        r.addArtifactArg(safe.core_tests);
    };
    if (tier == .full) {
        var debug_cfg = cfg;
        debug_cfg.strip = strip_override orelse false;
        const debug = artifacts(b, debug_cfg, .Debug);
        // ReleaseSafe keeps every safety check and the leak count, without the test allocator's stack trace at each
        // allocation and free: aarch64 macOS unwinds those from debug info so slowly that the Debug units outlast
        // their stage there.
        const units = switch (units_optimize) {
            .Debug => debug,
            .ReleaseSafe => safe,
        };
        for (units.unit_tests) |t| if (add(b, &stages, wanted, runner, dir, tier_name, t.stage, "units", 3600)) |r| {
            r.addArg("--");
            r.addArtifactArg(t.exe);
        };
        // Re-run the core suite with unknown cache sizes (ZPQ_HW_*=0) in ReleaseSafe (~2 min vs Debug's 10-41 min)
        // so x86 hosts catch raw zero-cache planner regressions without blowing the units-core shard budget.
        if (add(b, &stages, wanted, runner, dir, tier_name, "units-core-hw0", "units", 2400)) |r| {
            r.setEnvironmentVariable("ZPQ_HW_L1D_BYTES", "0");
            r.setEnvironmentVariable("ZPQ_HW_L2_BYTES", "0");
            r.setEnvironmentVariable("ZPQ_HW_L3_BYTES", "0");
            r.addArg("--");
            r.addArtifactArg(safe.unit_tests[0].exe);
        }
        if (add(b, &stages, wanted, runner, dir, tier_name, "integration", "units", 1800)) |r| {
            r.addArg("--");
            r.addArtifactArg(debug.integration_tests);
        }
    }
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "fanout-self", "units", 300)) |r| {
        r.addArg("--");
        r.addArtifactArg(safe.fanout_tests);
    };
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "arrow-ipc", "plain", 120)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/arrow_ipc.py", "--wide", "--work", parquet_dir, "--cli" });
        r.addArtifactArg(fast.cli);
        r.addArg("--lib");
        r.addArtifactArg(fast.libzpq_shared);
    };
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "check-self", "plain", 900)) |r| {
        // The runner, then the nightly wrapper: each must fail what it is there to reject.
        r.setEnvironmentVariable("ZIG", b.graph.zig_exe);
        r.addArgs(&.{ "--", "sh", "-ec", "\"$1\" tools/check/test_nightly_fuzz.py; shift; exec \"$@\"", "check-self", python });
        r.addArtifactArg(runner);
        r.addArgs(&.{ "--self-test", "--no-cache", "--duckdb", duckdb, "--python", python, "--work", b.pathJoin(&.{ parquet_dir, "check-self" }), "--zpq" });
        r.addArtifactArg(fast.cli);
    };
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "keyed-k0", "plain", 900)) |r| {
        // The new engine, then the earlier one, which still groups for the original worker protocol and row-group ranges.
        r.addArgs(&.{ "--", "sh", "-ec", "\"$@\" --engine spine; \"$@\" --engine today", "keyed-k0", python, "tools/check/keyed_k0.py", "--workdir" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "keyed-k0" }));
        r.addArg("--binary");
        r.addArtifactArg(fast.cli);
    };
    // Plain rows in order: at every budget the rows of a stable sort or a refusal for memory, and never a refusal where
    // the earlier engine answers. Without `--engine` the script compares the earlier engine's own routes.
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "rows-switch", "plain", 600)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/rows_switch.py", "--engine", "spine", "--workdir" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "rows-switch" }));
        r.addArg("--binary");
        r.addArtifactArg(fast.cli);
    };
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "group-meaning", "plain", 300)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/group_meaning.py", "--workdir" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "group-meaning" }));
        r.addArg("--binary");
        r.addArtifactArg(fast.cli);
    };
    // Several files of one table that disagree. The short run is the commit gate, at a fixed
    // seed: each pair draws one query shape, and the temporal, exactness and hold orders
    // (UINT64, INTEGER, DECIMAL, and INTEGER, FLOAT, DOUBLE, each in every file order) are
    // always there. The long run is the full gate. With no --seed the seed is the date.
    if (tier == .commit) if (add(b, &stages, wanted, runner, dir, tier_name, "mixed-files", "plain", 300)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/mixed_files.py", "--short", "--seed", "70", "--duckdb", duckdb, "--workdir" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "mixed-files" }));
        r.addArg("--check");
        r.addArtifactArg(runner);
        r.addArg("--zpq");
        r.addArtifactArg(fast.cli);
    };
    if (tier == .full) if (add(b, &stages, wanted, runner, dir, tier_name, "mixed-files", "plain", 3600)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/mixed_files.py", "--long", "--duckdb", duckdb, "--workdir" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "mixed-files" }));
        r.addArg("--check");
        r.addArtifactArg(runner);
        r.addArg("--zpq");
        r.addArtifactArg(fast.cli);
    };
    // Queries over several stages (windows, derived tables, set operations): a fixed seed of the fuzzer holds the new
    // engine to DuckDB in six output cells (about 2 minutes, 10 on the slowest Mac). The release gate runs it at
    // 500,000 queries.
    if (tier == .full) if (add(b, &stages, wanted, runner, dir, tier_name, "r-fuzz", "plain", 1800)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/fuzz_r.py", "--oracle", "duckdb", "--engine", "spine", "--check-pages", "--queries", "20000", "--seed", "70", "--out" });
        r.addArg(b.pathJoin(&.{ parquet_dir, "r-fuzz" }));
        r.addArg("--zpq");
        r.addArtifactArg(fast.cli);
    };
    // The scorecard's rules decide what a timing counts for (stalls, quarantine, the denominator): a gate too.
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "bench-self", "plain", 300)) |r| {
        r.addArgs(&.{
            "--",
            python,
            "-c",
            "import os, runpy, sys; os.environ['ZPQ_CHECK_BIN'] = sys.argv[1]; " ++
                "sys.argv = [sys.argv[0], 'discover', '-s', 'bench/tests']; runpy.run_module('unittest', run_name='__main__')",
        });
        r.addArtifactArg(runner);
    };
    // The packaging checks release.yml and Verify run, which need no build or network: the generated CLI docs and the
    // manual's pin, every doc the archive's man page and guides name being in the archive, the CHANGELOG section a
    // release publishes, and the runner's spawn paths. Failing here, a release's last step can't be the first to fail.
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "release-checks", "plain", 300)) |r| {
        r.addArgs(&.{ "--", "sh", "-ec", "\"$1\" tools/generate_cli_docs.py --check; \"$1\" tools/package_release.py --check-docs; " ++
            "\"$1\" tools/check/test_macho_tls.py; " ++
            "\"$1\" tools/check/test_runner_paths.py \"$2\"", "release-checks", python });
        r.addArtifactArg(runner);
    };
    // The committed parser is what the grammar makes (`vendor/liteparser/lp_parse.y`, Lemon pinned in the script).
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "grammar", "plain", 120)) |r| {
        r.addArgs(&.{ "--", "sh", "tools/grammar.sh", "check", b.graph.zig_exe });
    };
    // The C parser recurses only where it may, and no binary's TLS takes a large share of every thread's stack
    // (glibc carves static TLS out of it): the signal stack std keeps there in a safety-checked build, plus 32 KiB.
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "stack-lint", "plain", 300)) |r| {
        r.addArgs(&.{ "--", python, "tools/check/stack_lint.py", "--zig", b.graph.zig_exe });
        const safe_signal = (std.Options{}).signal_stack_size orelse 0;
        for ([_]struct { *std.Build.Step.Compile, u64 }{
            .{ fast.cli, 0 },
            .{ fast.libzpq_shared, 0 },
            .{ safe.core_tests, safe_signal },
        }) |t| {
            r.addArg("--tls");
            r.addArtifactArg(t[0]);
            r.addArg(b.fmt("{d}", .{t[1] + (32 << 10)}));
        }
        // Optimized Linux CLI and libzpq align every Zig function to 64 bytes via src/align.ld (>50% of all ELF
        // functions including prebuilt C archives; unaligned binaries sit around 25%).
        for ([_]*std.Build.Step.Compile{ fast.cli, fast.libzpq_shared }) |bin| {
            r.addArg("--align");
            r.addArtifactArg(bin);
            r.addArg("50");
        }
    };
    // The Linux release binaries are static musl, whose main-thread stack bounds glibc's tests would never see: the
    // guard's own tests run as one, on this host's architecture.
    if (tier != .edit and b.graph.host.result.os.tag == .linux) if (add(b, &stages, wanted, runner, dir, tier_name, "stack-musl", "plain", 600)) |r| {
        const wf = b.addWriteFiles();
        _ = wf.addCopyFile(b.path("src/test_skip.zig"), "test_skip.zig");
        _ = wf.addCopyFile(b.path("src/core/stack_guard.zig"), "core/stack_guard.zig");
        const entry = wf.add("entry.zig", "test {\n    _ = @import(\"core/stack_guard.zig\");\n}\n");
        const musl_target = b.resolveTargetQuery(std.Target.Query.parse(.{
            .arch_os_abi = b.fmt("{s}-linux-musl", .{@tagName(b.graph.host.result.cpu.arch)}),
        }) catch @panic("musl target"));
        const musl_test = b.addTest(.{
            .name = "stack-musl-test",
            .root_module = b.createModule(.{
                .root_source_file = entry,
                .target = musl_target,
                .optimize = .ReleaseSafe,
                .strip = if (tier == .commit or tier == .full) opt_cfg.strip else null,
                .link_libc = true,
            }),
        });
        declareLlvmMemory(musl_test, .ReleaseSafe, mem_small, false);
        // Once as the host has it, and once with no stack rlimit, where only a fixed cap bounds the main thread's.
        r.addArgs(&.{ "--", "sh", "-ec", "\"$1\"; if ulimit -s unlimited 2>/dev/null; then \"$1\"; fi", "stack-musl" });
        r.addArtifactArg(musl_test);
    };
    // The shipped Macs still compile (nothing runs): the Linux gate is where a Linux-only std call must fail.
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "cross-macos", "plain", 900)) |r| {
        r.addArgs(&.{ "--", b.graph.zig_exe, "build", "cross-macos", "-j2" });
    };
    // The browser reactors still compile for wasm32, where `usize` is 32 bits (nothing runs).
    if (tier != .edit) if (add(b, &stages, wanted, runner, dir, tier_name, "wasm-compile", "plain", 900)) |r| {
        r.addArgs(&.{ "--", b.graph.zig_exe, "build", "wasm-compile", "-j2" });
    };
    const Cases = struct { name: []const u8, files: []const []const u8, fresh: bool, timeout: u32, data: ?[]const u8 = null };
    // The full tier sweeps the commit cases in parts (cases-fresh-1..N, cpu-parity-1..N), so each part fits its stage,
    // and its shard's job, on a slow runner.
    const parts = if (tier == .full) caseParts(b, commit_cases) else &.{};
    var full_cases: std.ArrayList(Cases) = .empty;
    for (parts, 1..) |files, i| full_cases.append(b.allocator, .{ .name = b.fmt("cases-fresh-{d}", .{i}), .files = files, .fresh = true, .timeout = 3600 }) catch @panic("OOM");
    full_cases.appendSlice(b.allocator, &.{
        .{ .name = "corpus", .files = &.{"tools/check/cases/corpus.json"}, .fresh = true, .timeout = 1800 },
        .{ .name = "corpus-odd", .files = &.{ "tools/check/cases/corpus.json", "tools/check/cases/writer_wire.json" }, .fresh = true, .timeout = 1800 },
        .{ .name = "canonical", .files = &.{ "tools/check/cases/decode_errors.json", "tools/check/cases/hardware.json" }, .fresh = true, .timeout = 1800 },
        .{ .name = "clickbench", .files = &.{"tools/check/cases/clickbench.json"}, .fresh = true, .timeout = 7200, .data = clickbench },
    }) catch @panic("OOM");
    const case_stages: []const Cases = switch (tier) {
        .edit => &.{},
        .commit => &.{.{ .name = "cases", .files = commit_cases, .fresh = false, .timeout = 3600 }},
        .full => full_cases.items,
    };
    for (case_stages) |c| if (add(b, &stages, wanted, runner, dir, tier_name, c.name, "cases", c.timeout)) |r| {
        // Every query a case binds builds its expression program and holds it to the tree (`program_check.zig`); the
        // runner and every CLI it starts append what they did to this log, and the runner prints the sum.
        r.setEnvironmentVariable("ZPQ_EXPR_PARITY", "1");
        r.setEnvironmentVariable("ZPQ_EXPR_PARITY_LOG", b.fmt("{s}/expr-parity-{s}.log", .{ dir, c.name }));
        r.addArg("--");
        r.addArtifactArg(runner);
        if (tier == .commit and case_jobs != 1) r.addArgs(&.{ "--case-jobs", b.fmt("{d}", .{case_jobs}) });
        for (c.files) |f| r.addArgs(&.{ "--cases", f });
        r.addArgs(&.{ "--duckdb", duckdb, "--python", python, "--work", b.pathJoin(&.{ check_work, c.name }) });
        if (oracle_cache) |path| r.addArgs(&.{ "--cache", path });
        if (c.fresh) r.addArg("--no-cache");
        // Four rows at a time instead of 16384: also a small file is read in many steps, which end inside its runs and
        // its groups of eight packed values. What is answered or refused may not depend on that.
        if (std.mem.eql(u8, c.name, "corpus-odd")) r.addArgs(&.{ "--force", "ZPQ_TILE_ROWS=4" });
        if (c.data) |d| r.addArgs(&.{ "--data", d });
        r.addArg("--zpq");
        r.addArtifactArg(fast.cli);
    };
    if (tier == .full) {
        if (add(b, &stages, wanted, runner, dir, tier_name, "path-parity", "plain", 1800)) |r| {
            r.addArgs(&.{ "--", python, "tools/check/path_parity.py", "--duckdb", duckdb, "--out", b.pathJoin(&.{ parquet_dir, "path-parity" }), "--check" });
            r.addArtifactArg(runner);
            r.addArg("--zpq");
            r.addArtifactArg(fast.cli);
        }
        // Hardware choices must preserve output bytes: the same cases, answers only, through native-CPU and
        // baseline-CPU builds, must hash alike case for case. 2400 s per part, not 1800: the part holding
        // layout.json (one file, and most of the sweep's time) needed about 1300 s on the slowest runner seen.
        var base_cfg = opt_cfg;
        base_cfg.target = b.resolveTargetQuery(.{ .cpu_model = .baseline });
        base_cfg.parser_guard = cfg.parser_guard;
        const base_check = artifacts(b, base_cfg, .ReleaseSafe).check;
        const base_cli = artifacts(b, base_cfg, .ReleaseFast).cli;
        for (parts, 1..) |files, i| if (add(b, &stages, wanted, runner, dir, tier_name, b.fmt("cpu-parity-{d}", .{i}), "plain", 2400)) |r| {
            var script: std.ArrayList(u8) = .empty;
            script.appendSlice(b.allocator, "set -e; c=\"") catch @panic("OOM");
            for (files) |f| script.print(b.allocator, " --cases {s}", .{f}) catch @panic("OOM");
            script.appendSlice(b.allocator, "\"; w=\"$6\"; " ++
                "\"$1\" $c --zpq \"$2\" --work \"$w\" --python \"$5\" --answers-only --manifest \"$w-native.txt\" >/dev/null; " ++
                "\"$3\" $c --zpq \"$4\" --work \"$w\" --answers-only --reuse-fixtures --manifest \"$w-baseline.txt\" " ++
                ">/dev/null; \"$1\" manifest-diff \"$w-native.txt\" \"$w-baseline.txt\"") catch @panic("OOM");
            r.addArgs(&.{ "--", "sh", "-c", script.items, "cpu-parity" });
            r.addArtifactArg(runner);
            r.addArtifactArg(fast.cli);
            r.addArtifactArg(base_check);
            r.addArtifactArg(base_cli);
            r.addArg(python);
            r.addArg(b.pathJoin(&.{ parquet_dir, b.fmt("check-work-cpu-{d}", .{i}) }));
        };
        // A raised depth limit changes no answer (STACK-SAFETY-070 section 3.3, test 5): the same cases through the
        // same CLI, as it is and with `--max-expression-depth` raised past anything a case holds, hash alike case for
        // case, but for the cases that declare a depth refusal, which the raised limit removes.
        for (parts, 1..) |files, i| {
            const name = b.fmt("depth-parity-{d}", .{i});
            const r = add(b, &stages, wanted, runner, dir, tier_name, name, "plain", 2400) orelse continue;
            var script: std.ArrayList(u8) = .empty;
            script.appendSlice(b.allocator, "set -e; c=\"") catch @panic("OOM");
            for (files) |f| script.print(b.allocator, " --cases {s}", .{f}) catch @panic("OOM");
            script.appendSlice(b.allocator, "\"; w=\"$4\"; " ++
                "\"$1\" $c --zpq \"$2\" --work \"$w\" --python \"$3\" --answers-only --leave-out-depth-limited " ++
                "--manifest \"$w-default.txt\" >/dev/null; " ++
                "\"$1\" $c --zpq \"$2\" --work \"$w\" --answers-only --reuse-fixtures --leave-out-depth-limited " ++
                "--max-expression-depth 100000 --manifest \"$w-raised.txt\" >/dev/null; " ++
                "\"$1\" manifest-diff \"$w-default.txt\" \"$w-raised.txt\"") catch @panic("OOM");
            r.addArgs(&.{ "--", "sh", "-c", script.items, "depth-parity" });
            r.addArtifactArg(runner);
            r.addArtifactArg(fast.cli);
            r.addArg(python);
            r.addArg(b.pathJoin(&.{ parquet_dir, b.fmt("check-work-depth-{d}", .{i}) }));
        }
        if (add(b, &stages, wanted, runner, dir, tier_name, "contracts", "contracts", 1200)) |r| {
            r.addArgs(&.{ "--", python, "tools/check/contracts.py" });
            r.addArtifactArg(fast.cli);
            r.addArg("--lib");
            r.addArtifactArg(fast.libzpq_shared);
        }
        // Past DuckDB's default expression depth (STACK-SAFETY-070 section 3.3): zpq with its limit raised, DuckDB with
        // its limit and stack raised, PostgreSQL 16 and exact arithmetic (tools/check/deep.py). It starts a PostgreSQL
        // server of its own in the tier's scratch and stops it again; an engine's answer is never cached in a full run.
        // Every host runs it and each runs the legs its limits allow: Linux both engines, macOS both within its 64 MiB
        // stack limit, Windows zpq against the exact value alone (it has no `ulimit` to raise an engine's stack, and no
        // libzpq). A leg a host cannot run is reported absent in the receipt, never as passed.
        if (add(b, &stages, wanted, runner, dir, tier_name, "deep", "plain", 3600)) |r| {
            const scratch = b.pathJoin(&.{ parquet_dir, "check-work-deep" });
            r.addArgs(&.{ "--", python, "tools/check/deep.py", "--no-cache", "--duckdb", duckdb });
            r.addArgs(&.{ "--scratch", scratch, "--zpq" });
            r.addArtifactArg(fast.cli);
            if (b.graph.host.result.os.tag != .windows) {
                r.addArg("--lib");
                r.addArtifactArg(fast.libzpq_shared);
            }
        }
        // The C ABI plain and under ASan, the Python binding and the CLI/libzpq/Lambda byte parity; it builds its own.
        if (add(b, &stages, wanted, runner, dir, tier_name, "libzpq", "plain", 3600)) |r| {
            r.addArgs(&.{ "--", "bash", "tests/libzpq/run.sh" });
            r.setEnvironmentVariable("ZIG", b.graph.zig_exe);
            r.setEnvironmentVariable("OPTIMIZE", "ReleaseFast");
            r.setEnvironmentVariable("PYTHON", python);
            if (strip_opt) r.setEnvironmentVariable("ZIG_STRIP", "true");
        }
    }

    const verdict = b.addRunArtifact(runner);
    verdict.has_side_effects = true;
    var names: std.ArrayList(u8) = .empty;
    for (stages.items, 0..) |st, i| {
        if (i != 0) names.append(b.allocator, ',') catch @panic("OOM");
        names.appendSlice(b.allocator, st.name) catch @panic("OOM");
    }
    verdict.addArgs(&.{ "verdict", "--dir", dir, "--expect", names.items });
    if (stages.items.len != 0) verdict.step.dependOn(&stages.items[stages.items.len - 1].run.step);
    const check_step = b.step("check", "Run a gate: -Dtier=edit|commit|full [-Dshard=NAME]; receipts in zig-out/receipts");
    if (cfg.test_parts > 1) {
        check_step.dependOn(&b.addFail("-Dtest-parts is only for `zig build test-core`, not `zig build check` (the check gate runs test-core through zpq-check in one process)").step);
    } else {
        check_step.dependOn(&verdict.step);
    }

    const print_stages = b.addSystemCommand(&.{ "printf", "%s\n", names.items });
    print_stages.has_side_effects = true;
    b.step("check-stages", "Print the stage names of a gate (-Dtier=edit|commit|full [-Dshard=NAME])").dependOn(&print_stages.step);
}

/// The case files a tier runs: every file under tools/check/cases, less the full tier's own sweeps, and the type
/// contracts under tools/check/contracts.
fn caseFiles(b: *std.Build, full_only: bool) []const []const u8 {
    const full = [_][]const u8{ "corpus.json", "decode_errors.json", "hardware.json", "clickbench.json" };
    var out: std.ArrayList([]const u8) = .empty;
    for ([_][]const u8{ "tools/check/cases", "tools/check/contracts" }) |path| {
        if (full_only and !std.mem.endsWith(u8, path, "cases")) continue;
        var dir = b.root.openDir(b.graph.io, path, .{ .iterate = true }) catch @panic(path);
        defer dir.close(b.graph.io);
        var it = dir.iterate();
        while (it.next(b.graph.io) catch @panic(path)) |e| {
            if (e.kind != .file or !std.mem.endsWith(u8, e.name, ".json")) continue;
            const is_full = for (full) |f| {
                if (std.mem.eql(u8, f, e.name)) break true;
            } else false;
            if (is_full == full_only) out.append(b.allocator, b.fmt("{s}/{s}", .{ path, e.name })) catch @panic("OOM");
        }
    }
    std.mem.sort([]const u8, out.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.order(u8, x, y) == .lt;
        }
    }.lt);
    return out.items;
}

/// The commit cases in the full tier's parts, from tools/check/shards.json: `case_parts` parts, balanced by
/// `case_seconds` (each file's measured time; a file it doesn't list weighs as much as the heaviest it does, so a new
/// file can't overload a part unseen). Heaviest first, each file goes to the lightest part, so every file lands in
/// exactly one part and the split is the same on every host.
fn caseParts(b: *std.Build, files: []const []const u8) []const []const []const u8 {
    const text = b.root.root_dir.handle.readFileAlloc(b.graph.io, "tools/check/shards.json", b.allocator, .limited(1 << 20)) catch
        @panic("tools/check/shards.json");
    const Doc = struct { case_parts: usize = 1, case_seconds: ?std.json.ArrayHashMap(f64) = null };
    const doc = std.json.parseFromSliceLeaky(Doc, b.allocator, text, .{ .ignore_unknown_fields = true }) catch
        @panic("tools/check/shards.json");
    const Weighed = struct { file: []const u8, seconds: f64 };
    var heaviest: f64 = 1;
    if (doc.case_seconds) |m| for (m.map.values()) |v| {
        heaviest = @max(heaviest, v);
    };
    const weighed = b.allocator.alloc(Weighed, files.len) catch @panic("OOM");
    for (files, weighed) |f, *w| w.* = .{ .file = f, .seconds = if (doc.case_seconds) |m| m.map.get(std.fs.path.basename(f)) orelse heaviest else heaviest };
    std.mem.sort(Weighed, weighed, {}, struct {
        fn heavier(_: void, x: Weighed, y: Weighed) bool {
            return x.seconds > y.seconds or (x.seconds == y.seconds and std.mem.order(u8, x.file, y.file) == .lt);
        }
    }.heavier);
    const n = @max(doc.case_parts, 1);
    const lists = b.allocator.alloc(std.ArrayList([]const u8), n) catch @panic("OOM");
    const load = b.allocator.alloc(f64, n) catch @panic("OOM");
    for (lists, load) |*l, *t| {
        l.* = .empty;
        t.* = 0;
    }
    for (weighed) |w| {
        var i: usize = 0;
        for (load, 0..) |t, j| if (t < load[i]) {
            i = j;
        };
        lists[i].append(b.allocator, w.file) catch @panic("OOM");
        load[i] += w.seconds;
    }
    const out = b.allocator.alloc([]const []const u8, n) catch @panic("OOM");
    for (lists, out) |*l, *o| {
        std.mem.sort([]const u8, l.items, {}, struct {
            fn lt(_: void, x: []const u8, y: []const u8) bool {
                return std.mem.order(u8, x, y) == .lt;
            }
        }.lt);
        o.* = l.items;
    }
    return out;
}

/// The stages a full-tier shard runs, from tools/check/shards.json ({"shards": {NAME: {"stages": [...], ...}}}).
fn shardStages(b: *std.Build, name: []const u8) []const []const u8 {
    const text = b.root.root_dir.handle.readFileAlloc(b.graph.io, "tools/check/shards.json", b.allocator, .limited(1 << 20)) catch
        @panic("tools/check/shards.json");
    const Shard = struct { stages: []const []const u8 };
    const parsed = std.json.parseFromSliceLeaky(struct { shards: std.json.ArrayHashMap(Shard) }, b.allocator, text, .{ .ignore_unknown_fields = true }) catch
        @panic("tools/check/shards.json");
    const sh = parsed.shards.map.get(name) orelse std.debug.panic("-Dshard={s}: not in tools/check/shards.json", .{name});
    // Every shard makes its fixtures first.
    return std.mem.concat(b.allocator, []const u8, &.{ &.{"fixtures"}, sh.stages }) catch @panic("OOM");
}

/// What a step of the engine may not say must not compile: one build for each case in spine/refused_tests.zig.
fn refuseSteps(b: *std.Build, target: std.Build.ResolvedTarget, tests: *std.Build.Step) void {
    const cases = [_]struct { name: []const u8, says: []const u8 }{
        .{ .name = "stops_the_phase_from_its_middle", .says = "expected type '?noreturn', found 'u64'" },
        .{ .name = "has_more_but_no_way_to_ask", .says = "cannot initialize union field with uninstantiable type 'noreturn'" },
        .{ .name = "hands_out_rows_while_draining", .says = "cannot cast into error union payload 'spine.contract.Drained'" },
        .{ .name = "drains_in_the_middle_of_a_phase", .says = "only a keeper drains" },
        .{
            .name = "takes_codes_side_by_side_where_rows_are_missing",
            .says = "a row without a value may have a code that no dictionary has",
        },
    };
    const spine_mod = b.createModule(.{
        .root_source_file = srcFile(b, "spine.zig"),
        .target = target,
        .optimize = .Debug,
    });
    for (cases) |case| {
        const options = b.addOptions();
        options.addOption([]const u8, "name", case.name);
        const object = b.addObject(.{ .name = case.name, .root_module = b.createModule(.{
            .root_source_file = srcFile(b, "spine/refused_tests.zig"),
            .target = target,
            .optimize = .Debug,
            .imports = &.{
                .{ .name = "case", .module = options.createModule() },
                .{ .name = "spine", .module = spine_mod },
            },
        }) });
        object.expect_errors = .{ .contains = case.says };
        tests.dependOn(&object.step);
    }
}

/// Where every module's source lives: src/, or its copy in the build cache when src/ is read-only.
var staged_src: ?std.Build.LazyPath = null;

fn srcFile(b: *std.Build, rel: []const u8) std.Build.LazyPath {
    return if (staged_src) |dir| dir.path(b, rel) else b.path(b.fmt("src/{s}", .{rel}));
}

/// Each test root imports the `tests.gen.zig` beside it, written here from every file under its directory that
/// declares a test (less the directories other roots own). Zig finds a file's tests only through an import, so a
/// hand-kept list let new test files go unrun; this list cannot fall behind. Zig loads every imported file, test
/// blocks or not, so any build needs the lists. A writable tree gets them beside the roots (diagnostics keep pointing
/// into src/); a read-only one (a release built from a packaged tree) gets src/ staged in the build cache with the
/// lists added, and every module roots there.
fn generateTestRoots(b: *std.Build) void {
    b.graph.poisonCache();
    const io = b.graph.io;
    const Root = struct { dir: []const u8, file: []const u8 };
    const roots = [_]Root{
        .{ .dir = "", .file = "zpq.zig" },
        .{ .dir = "cli/", .file = "main.zig" },
        .{ .dir = "lambda/", .file = "main.zig" },
        .{ .dir = "service/", .file = "handler.zig" },
        .{ .dir = "libzpq/", .file = "libzpq.zig" },
    };
    var src = b.root.openDir(io, "src", .{ .iterate = true }) catch @panic("src");
    defer src.close(io);
    var lists: [roots.len]std.ArrayList([]const u8) = @splat(.empty);
    var walker = src.walk(b.allocator) catch @panic("OOM");
    defer walker.deinit();
    while (walker.next(io) catch @panic("src")) |e| {
        if (e.kind != .file or !std.mem.endsWith(u8, e.path, ".zig") or std.mem.endsWith(u8, e.path, "tests.gen.zig")) continue;
        const text = src.readFileAlloc(io, e.path, b.allocator, .limited(64 << 20)) catch @panic("src");
        if (@import("tools/check/import_order.zig").broken(b.allocator, e.path, text) catch @panic("OOM")) |target|
            std.process.fatal("src/{s} may not import src/{s}: tools/check/import_order.zig says what each part may use", .{ e.path, target });
        if (@import("tools/check/import_order.zig").forbiddenDebugPrint(e.path, text)) |line|
            std.process.fatal("src/{s}:{d} calls std.debug.print outside tests: use remote_url.redactPrintTo / stderrPrint / tracePrint instead", .{ e.path, line });
        if (!declaresTest(text)) continue;
        var owner: usize = 0;
        for (roots[1..], 1..) |r, i| if (std.mem.startsWith(u8, e.path, r.dir)) {
            owner = i;
        };
        const rel = e.path[roots[owner].dir.len..];
        if (std.mem.eql(u8, rel, roots[owner].file)) continue;
        lists[owner].append(b.allocator, b.dupe(rel)) catch @panic("OOM");
    }
    var texts: [roots.len][]const u8 = undefined;
    for (&lists, 0..) |*list, i| {
        std.mem.sort([]const u8, list.items, {}, struct {
            fn lt(_: void, x: []const u8, y: []const u8) bool {
                return std.mem.order(u8, x, y) == .lt;
            }
        }.lt);
        var text: std.ArrayList(u8) = .empty;
        text.appendSlice(b.allocator, "//! Generated by build.zig (generateTestRoots): the files under this root that declare tests.\n\ntest {\n") catch @panic("OOM");
        for (list.items) |f| text.print(b.allocator, "    _ = @import(\"{s}\");\n", .{f}) catch @panic("OOM");
        text.appendSlice(b.allocator, "}\n") catch @panic("OOM");
        texts[i] = text.items;
    }
    for (roots, texts) |r, text| {
        const path = b.fmt("{s}tests.gen.zig", .{r.dir});
        const old = src.readFileAlloc(io, path, b.allocator, .limited(1 << 20)) catch "";
        if (std.mem.eql(u8, old, text)) continue;
        src.writeFile(io, .{ .sub_path = path, .data = text }) catch break;
    } else return;
    const stage = b.addWriteFiles();
    const dir = stage.addCopyDirectory(b.path("src"), "src", .{ .exclude_extensions = &.{"tests.gen.zig"} });
    for (roots, texts) |r, text| _ = stage.add(b.fmt("src/{s}tests.gen.zig", .{r.dir}), text);
    staged_src = dir;
}

fn declaresTest(text: []const u8) bool {
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "test ") or std.mem.startsWith(u8, line, "test{")) return true;
    }
    return false;
}

/// Third-party modules and libraries every zpq module instance links. Built
/// once per (target, optimize) and shared, so dependency wiring lives in one
/// place however many option sets the build compiles.
const CoreDeps = struct {
    /// BoringSSL bindings — required for HTTPS to S3 (and any other TLS).
    boring_tls: *std.Build.Module,
    /// google/snappy 1.2.1 — vendor source-built, generic implementation.
    /// Replaces the hand-rolled zig snappy compressor (still used for
    /// decode-side fallback; the C version is 3-5× faster on compress).
    snappy: *std.Build.Module,
    /// facebook/zstd 1.5.7 — vendored (`vendor/zstd`, see vendor/README.md). Used for
    /// both encode (E2b) and decode. Zig stdlib's pure-Zig zstd
    /// decoder works correctly but is ~10× slower than libzstd on
    /// dict-encoded numeric column-chunks (perf profile 2026-05-06:
    /// 92% of CLI aggregate CPU time was in `std.compress.zstd`).
    /// Same library, different entry point — minor binary-size cost
    /// for a large perf win.
    zstd: *std.Build.Step.Compile,
    zstd_c: *std.Build.Module,
    /// ebiggers/libdeflate 1.26 — vendored (`vendor/libdeflate`, see vendor/README.md), decompression only: GZIP
    /// pages, about three times as fast as `std.compress.flate`.
    libdeflate: *std.Build.Step.Compile,
    libdeflate_c: *std.Build.Module,
    /// lz4/lz4 1.10.0 — vendored (`vendor/lz4`, see vendor/README.md), the block compressor only: LZ4_RAW pages are
    /// written with it and read with zpq's own decoder (src/core/parquet/lz4.zig).
    lz4: *std.Build.Step.Compile,
    lz4_c: *std.Build.Module,
    /// The SQL frontend's C parser. Only linked into modules built with
    /// `sql = true`; an unreferenced library step is never compiled.
    liteparser: *std.Build.Step.Compile,
    /// Node tree, arena, walker and unparser without the grammar or tokenizer,
    /// for `-Dsql=false` builds running flag queries through `src/spine`.
    liteparser_tree: *std.Build.Step.Compile,
    liteparser_c: *std.Build.Module,
    /// mimalloc, the process allocator of a musl release build (`mimallocLibrary`); null elsewhere.
    mimalloc: ?*std.Build.Step.Compile,
    /// `build_options.enable_profile` for every module instance.
    profile: bool = true,
    /// `build_options.version`: build.zig.zon's, plus `-Dprerelease`'s suffix.
    version: []const u8 = zon.version,

    fn init(
        b: *std.Build,
        target: std.Build.ResolvedTarget,
        optimize: std.lang.Optimize,
        fetch_prebuilt: bool,
        /// BoringSSL compiled from source, position-independent, for a shared library; else the pinned prebuilts.
        boringssl_from_source: bool,
        /// `-Dparser-guard`.
        parser_guard: bool,
    ) CoreDeps {
        // BoringSSL from source is the shared library's (libzpq) build: see `archivePic`.
        const shared = boringssl_from_source;
        const zstd = zstdLibrary(b, target, optimize, shared);
        const libdeflate = libdeflateLibrary(b, target, optimize, shared);
        const lz4 = lz4Library(b, target, optimize, shared);

        const liteparser_mod = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .pic = archivePic(shared),
            // Debug's C sanitizer keeps a stack slot per check, so the parser's tree walks (a recursion per level of
            // the query) take 13-36 KiB a level on arm64 and 4-13 KiB on x86_64 instead of under 1 KiB, and a query
            // nested a few hundred deep overflowed a Debug thread. The optimized modes keep their checks.
            .sanitize_c = if (optimize == .debug) .off else null,
        });
        const liteparser_flags = std.mem.concat(b.allocator, []const u8, &.{ &.{
            "-Wall",
            "-Wextra",
            "-Wno-unused-parameter",
            "-Wno-sign-compare",
            "-Wno-unused-variable",
            "-DNDEBUG",
        }, archiveFlags(target, shared) }) catch @panic("OOM");
        // The arena's own allocations, renamed on the command line: upstream's file stays as it is.
        const guard_flags: []const []const u8 = if (parser_guard)
            &.{ "-Dmalloc=zpq_guard_malloc", "-Dcalloc=zpq_guard_calloc", "-Dfree=zpq_guard_free" }
        else
            &.{};
        liteparser_mod.addCSourceFile(.{
            .file = b.path("vendor/liteparser/arena.c"),
            .flags = std.mem.concat(b.allocator, []const u8, &.{ liteparser_flags, guard_flags }) catch @panic("OOM"),
        });
        if (parser_guard) liteparser_mod.addCSourceFile(.{
            .file = b.path("vendor/liteparser/zpq/guard_alloc.c"),
            .flags = liteparser_flags,
        });
        liteparser_mod.addCSourceFiles(.{
            .root = b.path("vendor/liteparser"),
            .files = &.{
                "liteparser.c",
                "lp_tokenize.c",
                "lp_unparse.c",
                "parse.c",
            },
            .flags = liteparser_flags,
        });
        liteparser_mod.addIncludePath(b.path("vendor/liteparser"));

        const liteparser_tree_mod = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .pic = archivePic(shared),
            .sanitize_c = if (optimize == .debug) .off else null,
        });
        liteparser_tree_mod.addCSourceFile(.{
            .file = b.path("vendor/liteparser/arena.c"),
            .flags = std.mem.concat(b.allocator, []const u8, &.{ liteparser_flags, guard_flags }) catch @panic("OOM"),
        });
        if (parser_guard) liteparser_tree_mod.addCSourceFile(.{
            .file = b.path("vendor/liteparser/zpq/guard_alloc.c"),
            .flags = liteparser_flags,
        });
        liteparser_tree_mod.addCSourceFiles(.{
            .root = b.path("vendor/liteparser"),
            .files = &.{
                "liteparser.c",
                "lp_unparse.c",
            },
            .flags = liteparser_flags,
        });
        liteparser_tree_mod.addIncludePath(b.path("vendor/liteparser"));

        return .{
            .boring_tls = if (target.result.os.tag == .wasi) b.createModule(.{ .root_source_file = b.addWriteFiles().add("no_tls.zig", ""), .target = target, .optimize = optimize }) else b.dependency("boring_tls", .{
                .target = target,
                .optimize = optimize,
                .@"fetch-prebuilt" = fetch_prebuilt,
                .@"source-build" = boringssl_from_source,
            }).module("boring_tls"),
            .snappy = if (target.result.os.tag == .wasi) wasmSnappy(b, target, optimize) else b.dependency("snappy", .{
                .target = target,
                .optimize = optimize,
                .pic = archivePic(shared),
                .@"hidden-symbols" = hidesArchiveSymbols(target, shared),
            }).module("snappy"),
            .zstd = zstd,
            .zstd_c = zstdCModule(b, target, optimize, zstd),
            .libdeflate = libdeflate,
            .libdeflate_c = libdeflateCModule(b, target, optimize, libdeflate),
            .lz4 = lz4,
            .lz4_c = lz4CModule(b, target, optimize, lz4),
            .liteparser = b.addLibrary(.{
                .name = "liteparser",
                .root_module = liteparser_mod,
            }),
            .liteparser_tree = b.addLibrary(.{
                .name = "liteparser",
                .root_module = liteparser_tree_mod,
            }),
            .liteparser_c = liteparserCModule(b, target, optimize),
            .mimalloc = if (!shared and usesMimalloc(target, optimize)) mimallocLibrary(b, target, optimize) else null,
        };
    }
};

/// Whether `-Dparser-guard` can be built for `target`.
fn canGuardParser(target: std.Build.ResolvedTarget) bool {
    return switch (target.result.os.tag) {
        .linux, .macos => true,
        else => false,
    };
}

const CoreOptions = struct {
    /// Compile the SQL frontend (`build_options.enable_sql`) and link
    /// liteparser.
    sql: bool,
    /// Compile in the expression program's parity check (`build_options.expr_parity`).
    expr_parity: bool = false,
    /// Let `ZPQ_ENGINE` choose the engine (`build_options.engine_switch`).
    engine_switch: bool = false,
    /// What tells this program from another (`build_options.program`): the workers of a query all have to be the same one.
    /// Tests have the same whatever commit they are of, so that their build can come from the cache.
    revision: []const u8 = "tests",
    /// Register the module under this name for dependents
    /// (`b.dependency("zpq", ...).module(name)`).
    export_as: ?[]const u8 = null,
};

/// A zpq core module (src/zpq.zig) and the build_options module it was
/// compiled with; roots that branch on the same options import both.
const Core = struct {
    zpq: *std.Build.Module,
    build_options: *std.Build.Module,
};

/// The one place a zpq core module is assembled. Each distinct option set
/// needs its own module instance, because `build_options` is resolved at
/// comptime inside the zpq namespace.
fn addCoreModule(
    b: *std.Build,
    deps: CoreDeps,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    options: CoreOptions,
) Core {
    const opts = b.addOptions();
    opts.addOption(bool, "enable_sql", options.sql);
    opts.addOption(bool, "enable_profile", deps.profile);
    opts.addOption(bool, "expr_parity", options.expr_parity);
    opts.addOption(bool, "engine_switch", options.engine_switch);
    opts.addOption([]const u8, "version", deps.version);
    opts.addOption([]const u8, "program", b.fmt("{s}+{s}", .{ deps.version, @import("tools/build_revision.zig").identity(options.revision) }));
    opts.addOption(bool, "use_mimalloc", deps.mimalloc != null);
    const opts_mod = opts.createModule();

    // Frame pointers on: makes `perf record --call-graph=fp` produce clean
    // stacks instead of DWARF unwinding gaps. Cost is 0-2% on typical
    // workloads (validated 2026-05-07 against the regression suite —
    // medians within noise). Worth it for always-available flamegraphs.
    // Flip to `true` (or remove) if a hot path ever shows real register-
    // pressure regression.
    const module_options: std.Build.Module.CreateOptions = .{
        .root_source_file = srcFile(b, "zpq.zig"),
        .target = target,
        .optimize = optimize,
        .omit_frame_pointer = false,
        .imports = &.{
            .{ .name = "build_options", .module = opts_mod },
            .{ .name = "boring_tls", .module = deps.boring_tls },
            .{ .name = "snappy", .module = deps.snappy },
            .{ .name = "zstd_c", .module = deps.zstd_c },
            .{ .name = "libdeflate_c", .module = deps.libdeflate_c },
            .{ .name = "lz4_c", .module = deps.lz4_c },
        },
    };
    const zpq_mod = if (options.export_as) |name|
        b.addModule(name, module_options)
    else
        b.createModule(module_options);
    if (target.result.os.tag == .macos) zpq_mod.addCSourceFile(.{ .file = b.path("src/macos_tls.c") });
    if (target.result.os.tag == .windows) zpq_mod.linkSystemLibrary("ws2_32", .{});
    zpq_mod.linkLibrary(deps.zstd);
    zpq_mod.linkLibrary(deps.libdeflate);
    zpq_mod.linkLibrary(deps.lz4);
    if (deps.mimalloc) |lib| zpq_mod.linkLibrary(lib);
    zpq_mod.linkLibrary(if (options.sql) deps.liteparser else deps.liteparser_tree);
    zpq_mod.addIncludePath(b.path("vendor/liteparser"));
    zpq_mod.addImport("liteparser_c", deps.liteparser_c);
    return .{ .zpq = zpq_mod, .build_options = opts_mod };
}

/// What docs/zig-module.md tells a project to write, with the example as that project.
fn exampleModule(b: *std.Build, core: Core, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) *std.Build.Module {
    return b.createModule(.{
        .root_source_file = b.path("examples/query.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "zpq", .module = core.zpq }},
    });
}

// libc's initialization calls compiler-rt before constructors or Zig's main. Check at ELF entry, while only
// baseline instructions and raw syscalls are safe; the engine, allocator and compiler-rt keep their target CPU.
fn addCpuStart(b: *std.Build, exe: *std.Build.Step.Compile, target: std.Build.ResolvedTarget) void {
    if (target.result.cpu.arch != .x86_64 or target.result.os.tag != .linux or !target.result.abi.isMusl()) return;
    if (!std.Target.x86.featureSetHasAll(target.result.cpu.features, .{
        .avx, .avx2, .bmi, .bmi2, .fma, .f16c, .lzcnt, .movbe,
    })) return;

    var query = target.query;
    query.cpu_model = .baseline;
    query.cpu_features_add = .empty;
    query.cpu_features_sub = .empty;
    const module = b.createModule(.{
        .target = b.resolveTargetQuery(query),
        .optimize = .ReleaseFast,
        .stack_protector = false,
    });
    module.addCSourceFile(.{ .file = b.path("src/cpu_start.c"), .flags = &.{ "-ffreestanding", "-fno-builtin" } });
    exe.root_module.addObject(b.addObject(.{ .name = "cpu-start", .root_module = module }));
    exe.entry = .{ .symbol_name = "zpq_cpu_start" };
}

/// Start every function on a 64-byte cache line in optimized Linux CLI and libzpq builds so unrelated
/// code-size changes do not shift hot loops onto worse fetch or uop-cache addresses.
fn alignText(b: *std.Build, step: *std.Build.Step.Compile, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) void {
    if (target.result.os.tag != .linux or (optimize != .fast and optimize != .small)) return;
    step.link_function_sections = true;
    if (step.kind == .exe or step.linkage == .dynamic) {
        step.setLinkerScript(b.path("src/align.ld"));
    }
}

const Binary = enum { cli, lambda };

/// A binary's root module plus the zpq core module it imports.
const BinaryModules = struct {
    /// The binary's root_source_file module (cli/main.zig or lambda/main.zig).
    root: *std.Build.Module,
    /// The zpq module (src/zpq.zig) wired with this binary's build_options.
    zpq: *std.Build.Module,
};

fn addBinaryModules(
    b: *std.Build,
    deps: CoreDeps,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    binary: Binary,
    sql: bool,
    strip: bool,
    expr_parity: bool,
    engine_switch: bool,
    revision: []const u8,
) BinaryModules {
    const is_lambda = binary == .lambda;
    // Both the CLI and the Lambda have the SQL parser, unless `-Dsql=false`; libzpq always has it. What a larger program
    // costs a cold start isn't its size but the blocks of 128 KiB that its code is spread over, about 1 ms for each that
    // is touched: src/lambda/layout.ld keeps those few, and has to be made again when the code of a first request moves
    // (docs/lambda_capabilities.md).
    const enable_sql = sql;
    const core = addCoreModule(b, deps, target, optimize, .{ .sql = enable_sql, .expr_parity = expr_parity, .engine_switch = engine_switch, .revision = revision });

    const root_mod = b.createModule(.{
        .root_source_file = srcFile(b, if (is_lambda) "lambda/main.zig" else "cli/main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = strip,
        .omit_frame_pointer = false,
        // libc gives us getaddrinfo; under -O ReleaseSmall + musl static
        // it adds ~150 KB which is dwarfed by BoringSSL anyway. Until
        // we ship our own DNS resolver, this is the right tradeoff.
        .link_libc = true,
        .imports = &.{
            .{ .name = "zpq", .module = core.zpq },
            .{ .name = "build_options", .module = core.build_options },
            .{ .name = "boring_tls", .module = deps.boring_tls },
            .{ .name = "snappy", .module = deps.snappy },
        },
    });
    root_mod.linkLibrary(if (enable_sql) deps.liteparser else deps.liteparser_tree);
    root_mod.addIncludePath(b.path("vendor/liteparser"));
    if (is_lambda) root_mod.addImport("service", serviceModule(b, target, optimize, core.zpq));

    return .{ .root = root_mod, .zpq = core.zpq };
}

/// The JSON request handler the Lambda and libzpq share (src/service/handler.zig).
fn serviceModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    zpq_mod: *std.Build.Module,
) *std.Build.Module {
    return b.createModule(.{
        .root_source_file = srcFile(b, "service/handler.zig"),
        .target = target,
        .optimize = optimize,
        .omit_frame_pointer = false,
        .link_libc = true,
        .imports = &.{.{ .name = "zpq", .module = zpq_mod }},
    });
}

/// Translates a one-off C header into a module. Replaces `@cImport`, which
/// Zig 0.17 removed. Source-tree headers are copied next to the generated
/// wrapper so their contents enter translate-c's cache key when multiple
/// worktrees share one local cache.
fn cHeaderModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    name: []const u8,
    contents: []const u8,
    headers: []const struct { []const u8, std.Build.LazyPath },
) *std.Build.Step.TranslateC {
    const wf = b.addWriteFiles();
    for (headers) |h| _ = wf.addCopyFile(h[1], h[0]);
    const header = wf.add(name, contents);
    return b.addTranslateC(.{
        .root_source_file = header,
        .target = target,
        .optimize = optimize,
    });
}

/// An archive a shared library (libzpq) links is position-independent, which musl targets otherwise are not, and
/// hides its symbols (`archiveFlags`), so the library exports its own API alone on every target, not only where its
/// version script applies (ELF). The CLI's and the Lambda's archives keep the target's defaults, but for hidden
/// symbols on macOS, where an executable exports every global symbol it links (vendor/boring_tls/build.zig).
fn archivePic(shared: bool) ?bool {
    return if (shared) true else null;
}

fn hidesArchiveSymbols(target: std.Build.ResolvedTarget, shared: bool) bool {
    return shared or target.result.os.tag.isDarwin();
}

fn archiveFlags(target: std.Build.ResolvedTarget, shared: bool) []const []const u8 {
    return if (hidesArchiveSymbols(target, shared)) &.{"-fvisibility=hidden"} else &.{};
}

/// A release build over musl takes mimalloc as its process allocator (`core.memory.processAllocator`): musl's malloc
/// and Zig's `smp_allocator` both map and unmap pages as allocation-heavy folds grow, and every `munmap` stalls the
/// other threads. glibc, macOS, Debug/ReleaseSafe and libzpq keep their heaps; the C codecs keep musl's malloc, since
/// mimalloc is built without `MI_MALLOC_OVERRIDE`.
fn usesMimalloc(target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) bool {
    return target.result.os.tag == .linux and target.result.abi.isMusl() and
        (optimize == .fast or optimize == .small);
}

/// mimalloc (vendor/mimalloc, microsoft/mimalloc, vendor/README.md) as upstream builds it: one translation unit.
fn mimallocLibrary(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
) *std.Build.Step.Compile {
    const lib = b.addLibrary(.{
        .linkage = .static,
        .name = "mimalloc",
        .root_module = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true }),
    });
    lib.root_module.addCSourceFiles(.{ .root = b.path("vendor/mimalloc/src"), .files = &.{"static.c"}, .flags = &.{
        "-DNDEBUG",
        "-DMI_STATIC_LIB",
        "-fno-builtin-malloc",
        "-ftls-model=initial-exec",
    } });
    lib.root_module.addIncludePath(b.path("vendor/mimalloc/include"));
    return lib;
}

/// libzstd from `vendor/zstd/lib`: compression and decompression, no pre-1.0 legacy decoders
/// (`ZSTD_LEGACY_SUPPORT=0`), no dictionary builder, and the x86-64 Huffman decoder in assembly.
fn zstdLibrary(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    shared: bool,
) *std.Build.Step.Compile {
    const lib = b.addLibrary(.{
        .linkage = .static,
        .name = "zstd",
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .pic = archivePic(shared),
        }),
    });
    const root = b.path("vendor/zstd/lib");
    lib.root_module.addCSourceFiles(.{ .root = root, .files = &.{
        "common/zstd_common.c",
        "common/threading.c",
        "common/entropy_common.c",
        "common/fse_decompress.c",
        "common/xxhash.c",
        "common/error_private.c",
        "common/pool.c",
        "compress/fse_compress.c",
        "compress/huf_compress.c",
        "compress/zstd_double_fast.c",
        "compress/zstd_compress_literals.c",
        "compress/zstdmt_compress.c",
        "compress/zstd_compress_superblock.c",
        "compress/zstd_opt.c",
        "compress/zstd_compress.c",
        "compress/zstd_compress_sequences.c",
        "compress/hist.c",
        "compress/zstd_ldm.c",
        "compress/zstd_lazy.c",
        "compress/zstd_preSplit.c",
        "compress/zstd_fast.c",
        "decompress/zstd_decompress.c",
        "decompress/huf_decompress.c",
        "decompress/zstd_ddict.c",
        "decompress/zstd_decompress_block.c",
    }, .flags = archiveFlags(target, shared) });
    // zpq's AVX-512 Huffman encoder, wired in by patches/0001 (vendor/README.md). Every target builds it; off x86-64
    // it is a stub and zstd's own encoder runs. huf4x_check.c is for the unit tests: nothing else references it, so
    // nothing else links it.
    lib.root_module.addCSourceFiles(.{ .root = b.path("vendor/zstd/zpq"), .files = &.{
        "huf4x_avx512.c",
        "huf4x_check.c",
    }, .flags = archiveFlags(target, shared) });
    lib.root_module.addCMacro("ZPQ_HUF4X_AVX512", "1");
    if (target.result.cpu.arch == .x86_64) {
        lib.root_module.addAssemblyFile(b.path("vendor/zstd/lib/decompress/huf_decompress_amd64.S"));
    } else {
        lib.root_module.addCMacro("ZSTD_DISABLE_ASM", "");
    }
    // zstd marks its API default-visibility itself; empty, these leave it to -fvisibility.
    if (hidesArchiveSymbols(target, shared)) {
        for ([_][]const u8{ "ZSTDLIB_VISIBLE", "ZSTDERRORLIB_VISIBLE", "ZDICTLIB_VISIBLE" }) |m| lib.root_module.addCMacro(m, "");
    }
    lib.root_module.addCMacro("ZSTD_LEGACY_SUPPORT", "0");
    if (target.result.os.tag != .wasi) lib.root_module.addCMacro("ZSTD_MULTITHREAD", "1");
    lib.installHeader(b.path("vendor/zstd/lib/zstd.h"), "zstd.h");
    lib.installHeader(b.path("vendor/zstd/lib/zdict.h"), "zdict.h");
    lib.installHeader(b.path("vendor/zstd/lib/zstd_errors.h"), "zstd_errors.h");
    return lib;
}

fn zstdCModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    zstd_lib: *std.Build.Step.Compile,
) *std.Build.Module {
    // The static-linking API (ZSTD_compressSequences) is safe: libzstd is vendored and linked statically.
    const tc = cHeaderModule(b, target, optimize, "zstd_c.h", "#define ZSTD_STATIC_LINKING_ONLY\n#include <zstd.h>\n", &.{});
    // The header tree is a WriteFile step the library step does not depend on; addIncludePath orders
    // translate-c after it. An `.other_step` include dir skipped that edge and raced the maker into a panic.
    tc.addIncludePath(zstd_lib.getEmittedIncludeTree());
    return tc.createModule();
}

/// libdeflate from `vendor/libdeflate`: the decompression sources only (DEFLATE and its gzip framing, CRC-32, the
/// allocator), with the x86 and arm CPU-feature probes, each of which compiles to nothing on other architectures.
/// libdeflate chooses its CPU-specific paths at run time and keeps a portable one for everything else.
fn libdeflateLibrary(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    shared: bool,
) *std.Build.Step.Compile {
    const lib = b.addLibrary(.{
        .linkage = .static,
        .name = "deflate",
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .pic = archivePic(shared),
        }),
    });
    lib.root_module.addCSourceFiles(.{ .root = b.path("vendor/libdeflate/lib"), .files = &.{
        "deflate_decompress.c",
        "gzip_decompress.c",
        "crc32.c",
        "utils.c",
        "x86/cpu_features.c",
        "arm/cpu_features.c",
    }, .flags = archiveFlags(target, shared) });
    // As for zstd, with patches/0001 (vendor/README.md) making the macro overridable.
    if (hidesArchiveSymbols(target, shared)) lib.root_module.addCMacro("LIBDEFLATE_EXPORT_SYM", "");
    lib.root_module.addIncludePath(b.path("vendor/libdeflate"));
    lib.installHeader(b.path("vendor/libdeflate/libdeflate.h"), "libdeflate.h");
    return lib;
}

fn libdeflateCModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    lib: *std.Build.Step.Compile,
) *std.Build.Module {
    const tc = cHeaderModule(b, target, optimize, "libdeflate_c.h", "#include <libdeflate.h>\n", &.{});
    tc.addIncludePath(lib.getEmittedIncludeTree());
    return tc.createModule();
}

/// liblz4 from `vendor/lz4`: `lz4.c`, the block format (no frames, no HC), as upstream builds it.
fn lz4Library(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    shared: bool,
) *std.Build.Step.Compile {
    const lib = b.addLibrary(.{
        .linkage = .static,
        .name = "lz4",
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .pic = archivePic(shared),
        }),
    });
    lib.root_module.addCSourceFiles(.{
        .root = b.path("vendor/lz4"),
        .files = &.{"lz4.c"},
        .flags = archiveFlags(target, shared),
    });
    if (hidesArchiveSymbols(target, shared)) lib.root_module.addCMacro("LZ4LIB_VISIBILITY", ""); // as for zstd
    lib.installHeader(b.path("vendor/lz4/lz4.h"), "lz4.h");
    return lib;
}

fn lz4CModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    lib: *std.Build.Step.Compile,
) *std.Build.Module {
    const tc = cHeaderModule(b, target, optimize, "lz4_c.h", "#include <lz4.h>\n", &.{});
    tc.addIncludePath(lib.getEmittedIncludeTree());
    return tc.createModule();
}

fn liteparserCModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
) *std.Build.Module {
    const tc = cHeaderModule(b, target, optimize, "liteparser_c.h",
        \\#include "liteparser.h"
        \\#include "arena.h"
        \\
    , &.{
        .{ "liteparser.h", b.path("vendor/liteparser/liteparser.h") },
        .{ "arena.h", b.path("vendor/liteparser/arena.h") },
    });
    return tc.createModule();
}

fn validPrerelease(pre: []const u8) bool {
    var ids = std.mem.splitScalar(u8, pre, '.');
    while (ids.next()) |id| {
        if (id.len == 0) return false;
        for (id) |c| if (!std.ascii.isAlphanumeric(c) and c != '-') return false;
    }
    return true;
}

/// A browser reactor's module (`src/wasm.zig` over the core), serial or on shared memory. `spine`: with the new engine
/// whichever one `src/frontend/route.zig` has for everybody, and with the call that tests compare it by.
const WasmEngine = struct { root: *std.Build.Module, core: Core, deps: CoreDeps };

fn wasmEngine(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    threaded: bool,
    spine: bool,
) WasmEngine {
    var deps = CoreDeps.init(b, target, optimize, false, false, false);
    deps.profile = false;
    const core = addCoreModule(b, deps, target, optimize, .{ .sql = true });
    core.zpq.single_threaded = !threaded;
    const reactor = b.addOptions();
    reactor.addOption(bool, "spine", spine);
    const root = b.createModule(.{
        .root_source_file = b.path("src/wasm.zig"),
        .target = target,
        .optimize = optimize,
        .single_threaded = !threaded,
        .link_libc = true,
        .imports = &.{
            .{ .name = "zpq", .module = core.zpq },
            .{ .name = "reactor", .module = reactor.createModule() },
        },
    });
    return .{ .root = root, .core = core, .deps = deps };
}

/// `zig build wasm-compile`: type-check, without linking or installing, the browser reactors (serial, and shared-memory
/// with atomics) for wasm32-wasi, each with the engine that everybody has and with the new one (`bind`, `choose`,
/// `drive`, all steps, and sinks). Their integers are 32 bits wide, so a `usize` that holds a 64-bit count is a compile
/// error here, on the host that wrote it, rather than in the site's playground build. The commit tier runs it as the
/// `wasm-compile` stage. Each engine is an object nothing consumes, so Zig analyzes the code and skips code generation.
fn addWasmCompile(b: *std.Build) void {
    const step = b.step("wasm-compile", "Type-check the serial and threaded WASI browser reactors and spine engine (no code generated)");
    const serial = b.resolveTargetQuery(.{ .cpu_arch = .wasm32, .os_tag = .wasi });
    const atomics = b.resolveTargetQuery(.{
        .cpu_arch = .wasm32,
        .os_tag = .wasi,
        .cpu_features_add = std.Target.wasm.featureSet(&.{ .atomics, .bulk_memory }),
    });
    for ([_]struct { std.Build.ResolvedTarget, bool }{ .{ serial, false }, .{ atomics, true } }) |v| {
        for ([_]bool{ false, true }) |spine| step.dependOn(&b.addObject(.{
            .name = if (spine) "zpq-spine-wasm-check" else "zpq-wasm-check",
            .root_module = wasmEngine(b, v[0], .ReleaseSafe, v[1], spine).root,
        }).step);
    }
}

fn linkWasmReactor(
    b: *std.Build,
    name: []const u8,
    root: *std.Build.Module,
    core: Core,
    deps: CoreDeps,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    threaded: bool,
    exports: []const []const u8,
) *std.Build.Step.Compile {
    // Zig 0.17 cannot build its C heap in a threaded WASM compilation. Compile
    // the engine to an object, then link it with a separately locked serial heap.
    const exe = if (threaded) blk: {
        const engine = b.addObject(.{ .name = b.fmt("{s}-engine", .{name}), .root_module = root });
        const heap = b.addObject(.{ .name = b.fmt("{s}-heap", .{name}), .root_module = b.createModule(.{
            .root_source_file = b.path("src/wasm_heap.zig"),
            .target = target,
            .optimize = optimize,
            .single_threaded = true,
            .link_libc = true,
        }) });
        const link = b.createModule(.{ .target = target, .optimize = optimize, .single_threaded = true, .link_libc = true, .link_libcpp = true });
        // Place the lock object before codec archives so its thread-safe `__cxa_guard_*` hooks satisfy
        // `libsnappy.a` before `wasm-ld` can extract single-threaded `cxa_guard.o` from `libc++abi.a`.
        link.addObject(b.addObject(.{ .name = b.fmt("{s}-lock", .{name}), .root_module = b.createModule(.{
            .root_source_file = b.path("src/wasm_lock.zig"),
            .target = target,
            .optimize = optimize,
            .single_threaded = false,
        }) }));
        // Keep codec archives on the final link. build-obj with archives produces
        // an archive rather than the standalone engine object required here.
        link.link_objects.appendSlice(b.allocator, core.zpq.link_objects.items) catch @panic("OOM");
        core.zpq.link_objects.clearRetainingCapacity();
        link.link_objects.appendSlice(b.allocator, deps.snappy.link_objects.items) catch @panic("OOM");
        deps.snappy.link_objects.clearRetainingCapacity();
        link.addObject(engine);
        link.addObject(heap);
        break :blk b.addExecutable(.{ .name = name, .root_module = link });
    } else b.addExecutable(.{ .name = name, .root_module = root });
    exe.entry = .disabled;
    exe.wasi_exec_model = .reactor;
    exe.root_module.export_symbol_names = exports;
    root.strip = true;
    exe.root_module.strip = true;
    exe.export_memory = true;
    if (threaded) {
        exe.import_memory = true;
        exe.shared_memory = true;
        exe.initial_memory = 32 << 20;
        exe.max_memory = 1 << 30;
    }
    exe.stack_size = 8 << 20;
    return exe;
}

/// Browser reactor: a whole Parquet buffer and a JSON request, with no native I/O graph.
fn addWasm(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) void {
    const threaded = b.option(bool, "wasm-threads", "Build the shared-memory WASI browser reactor") orelse false;
    if (threaded and !target.result.cpu.has(.wasm, .atomics))
        @panic("-Dwasm-threads needs -Dcpu=baseline+atomics+bulk_memory");
    for ([_]bool{ false, true }) |spine| {
        const built = wasmEngine(b, target, optimize, threaded, spine);
        const name = if (spine) "zpq-wasm-spine" else "zpq-wasm";
        var exports: std.ArrayList([]const u8) = .empty;
        const always = [_][]const u8{ "zpq_alloc", "zpq_free", "zpq_run", "zpq_response_ptr", "zpq_response_len" };
        exports.appendSlice(b.allocator, &always) catch @panic("OOM");
        const pool = [_][]const u8{ "zpq_pool_threads", "wasi_thread_start" };
        if (threaded) exports.appendSlice(b.allocator, &pool) catch @panic("OOM");
        if (spine) exports.append(b.allocator, "zpq_spine_run") catch @panic("OOM");
        const names = exports.items;
        const exe = linkWasmReactor(b, name, built.root, built.core, built.deps, target, optimize, threaded, names);
        const what = "Build the WASI browser reactor";
        const step = b.step(name, if (spine) what ++ " with the new engine, to compare" else what);
        step.dependOn(&b.addInstallArtifact(exe, .{}).step);
    }
}

fn wasmSnappy(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) *std.Build.Module {
    const root = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true, .link_libcpp = true, .single_threaded = !target.result.cpu.has(.wasm, .atomics) });
    root.addCMacro("_WASI_EMULATED_MMAN", "1");
    root.linkSystemLibrary("wasi-emulated-mman", .{});
    root.addIncludePath(b.path("vendor/snappy"));
    root.addCSourceFiles(.{ .root = b.path("vendor/snappy"), .files = &.{ "snappy.cc", "snappy-c.cc", "snappy-sinksource.cc", "snappy-stubs-internal.cc" }, .flags = &.{ "-std=c++17", "-DHAVE_CONFIG_H", "-fno-exceptions", "-fno-rtti" } });
    const lib = b.addLibrary(.{ .name = "snappy", .root_module = root });
    const mod = b.createModule(.{ .root_source_file = b.path("vendor/snappy/root.zig"), .target = target, .optimize = optimize });
    const tc = b.addTranslateC(.{ .root_source_file = b.path("vendor/snappy/snappy-c.h"), .target = target, .optimize = optimize });
    mod.addImport("snappy_c", tc.createModule());
    mod.linkLibrary(lib);
    return mod;
}
