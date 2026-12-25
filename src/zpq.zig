//! zpq — pure sans-IO core surface.
//!
//! Anything I/O-related lives behind the io.* namespace and must satisfy
//! io.strategy.assertIsIOStrategy. Anything in core.* is pure logic and
//! must remain free of allocations beyond what callers pass in.

pub const fanout = @import("fanout.zig");
/// Version and revision. Another program may mean something else by the same query.
pub const program: []const u8 = @import("build_options").program;
pub const core = struct {
    pub const path_registry = @import("core/path_registry.zig");
    pub const selected_batch = @import("core/selected_batch.zig");
    pub const schema = @import("core/schema.zig");
    pub const thrift = @import("core/thrift.zig");
    pub const consumer = @import("core/consumer.zig");
    pub const invariant = @import("core/invariant.zig");
    pub const scan = @import("core/scan.zig");
    pub const result_program = @import("core/result_program.zig");
    pub const diag = @import("core/diag.zig");
    pub const remote_url = @import("core/remote_url.zig");
    pub const spawn = @import("core/spawn.zig");
    pub const stack_guard = @import("core/stack_guard.zig");
    pub const limits = @import("core/limits.zig");
    pub const rules = @import("core/rules.zig");
    pub const resolver = @import("core/resolver.zig");
    pub const meaning = @import("core/meaning.zig");
    pub const huge_pages = @import("core/huge_pages.zig");
    pub const memory = @import("core/memory.zig");
    pub const join_lookup = @import("core/join/lookup.zig");
    pub const hash_join = @import("core/join/hash_join.zig");
    pub const filter = struct {
        pub const ast = @import("core/filter/ast.zig");
        pub const encoded = @import("core/filter/encoded.zig");
        pub const parser = @import("core/filter/parser.zig");
        pub const prune = @import("core/filter/prune.zig");
        pub const membership = @import("core/filter/membership.zig");
        pub const nanprobe = @import("core/filter/nanprobe.zig");
        pub const selection = @import("core/filter/selection.zig");
        pub const eval = @import("core/filter/eval.zig");
        pub const in_set = @import("core/filter/in_set.zig");
        pub const partition = @import("core/filter/partition.zig");
    };
    pub const expr = struct {
        pub const syntax = @import("core/expr/syntax.zig");
        pub const key_pack = @import("core/expr/key_pack.zig");
        pub const ast = @import("core/expr/ast.zig");
        pub const program = @import("core/expr/program.zig");
        pub const program_check = @import("core/expr/program_check.zig");
        pub const vec = @import("core/expr/vec.zig");
        pub const parser = @import("core/expr/parser.zig");
        pub const eval = @import("core/expr/eval.zig");
        pub const agg = @import("core/expr/agg.zig");
        // The SQL frontend (CLI and libzpq) is excluded from the Lambda
        // build, so the module isn't compiled there (no @cImport, no C dep).
        pub const sql_parser = if (@import("build_options").enable_sql)
            @import("core/expr/sql_parser.zig")
        else
            struct {
                /// What options hold a pointer to. Without the parser nobody makes one.
                pub const ParsedQuery = struct {};
            };
        pub const sql_setops = @import("core/expr/sql_setops.zig");
        pub const sql_cte = @import("core/expr/sql_cte.zig");
        pub const sql_columns = @import("core/expr/sql_columns.zig");
        pub const sql_values = if (@import("build_options").enable_sql)
            @import("core/expr/sql_values.zig")
        else
            struct {};
        pub const sql_unnest = if (@import("build_options").enable_sql)
            @import("core/expr/sql_unnest.zig")
        else
            struct {};
        pub const window_plan = @import("core/expr/window_plan.zig");
        pub const sql_windows = if (@import("build_options").enable_sql)
            @import("core/expr/sql_windows.zig")
        else
            struct {};
        pub const stage_plan = if (@import("build_options").enable_sql)
            @import("core/expr/stage_plan.zig")
        else
            struct {};
        pub const sql_grouping = @import("core/expr/sql_grouping.zig");
        pub const sql_items = if (@import("build_options").enable_sql)
            @import("core/expr/sql_items.zig")
        else
            struct {};
        pub const sql_join = if (@import("build_options").enable_sql)
            @import("core/expr/sql_join.zig")
        else
            struct {};
        pub const sql_join_stage = if (@import("build_options").enable_sql)
            @import("core/expr/sql_join_stage.zig")
        else
            struct {};
        pub const sql_literals = if (@import("build_options").enable_sql)
            @import("core/expr/sql_literals.zig")
        else
            struct {};
    };
    pub const system = @import("core/system.zig");
    pub const bytes = @import("core/bytes.zig");
    pub const csv = struct {
        pub const scan = @import("core/csv/scan.zig");
        pub const types = @import("core/csv/types.zig");
    };
    pub const writer = struct {
        pub const fastpath = @import("core/writer/fastpath.zig");
        pub const encoder = @import("core/writer/encoder.zig");
        pub const streaming = @import("core/writer/streaming.zig");
        pub const page_index = @import("core/writer/page_index.zig");
    };
    pub const parquet = struct {
        pub const metadata = @import("core/parquet/metadata.zig");
        pub const schema_tree = @import("core/parquet/schema_tree.zig");
        pub const snappy = @import("core/parquet/snappy.zig");
        pub const lz4 = @import("core/parquet/lz4.zig");
        pub const compression = @import("core/parquet/compression.zig");
        pub const page = @import("core/parquet/page.zig");
        pub const column = @import("core/parquet/column.zig");
        pub const decimal = @import("core/parquet/decimal.zig");
        pub const statistics = @import("core/parquet/statistics.zig");
        pub const bloom = @import("core/parquet/bloom.zig");
        pub const int96 = @import("core/parquet/int96.zig");
        pub const fuzz_decode = @import("core/parquet/fuzz_decode.zig");
        pub const encoding = struct {
            pub const plain = @import("core/parquet/encoding/plain.zig");
            pub const hybrid_rle = @import("core/parquet/encoding/hybrid_rle.zig");
            pub const rle_dict = @import("core/parquet/encoding/rle_dict.zig");
            pub const delta_binary_packed = @import("core/parquet/encoding/delta_binary_packed.zig");
            pub const delta_byte_array = @import("core/parquet/encoding/delta_byte_array.zig");
        };
    };
};

pub const frontend = @import("frontend.zig");
pub const route = @import("frontend/route.zig");
pub const engine = @import("engine.zig");
pub const spine = if (@import("build_options").enable_sql) @import("spine/query.zig") else struct {};
pub const clock = @import("clock.zig");
pub const profile = @import("profile.zig");
pub const profile_summary = @import("profile_summary.zig");
pub const output_publication = @import("output_publication.zig");
pub const local_fs = @import("local_fs.zig");
pub const cpu_level = @import("cpu_level.zig");
pub const test_skip = @import("test_skip.zig");

pub const io = struct {
    pub const strategy = @import("io/strategy.zig");
    pub const loop = @import("io/loop.zig");
    pub const tls = @import("io/tls.zig");
    pub const sigv4 = @import("io/sigv4.zig");
    pub const azure_auth = @import("io/azure_auth.zig");
    pub const fake_azure = if (@import("builtin").is_test) @import("io/fake_azure.zig") else struct {};
    pub const fake_s3 = if (@import("builtin").is_test) @import("io/fake_s3.zig") else struct {};
    pub const http = @import("io/http.zig");
    pub const s3 = @import("io/s3.zig");
    pub const same_object = @import("io/same_object.zig");
    pub const pool = @import("io/pool.zig");
    pub const invoke = @import("io/invoke.zig");
    pub const coalescer = @import("io/coalescer.zig");
    pub const work_cursor = @import("io/work_cursor.zig");
    pub const multipart_sink = @import("io/multipart_sink.zig");
    pub const meta_cache = @import("io/meta_cache.zig");
    pub const local_reader = @import("io/local_reader.zig");
    pub const retry = @import("io/retry.zig");
};

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}

pub const test_scratch = @import("test_scratch.zig");
