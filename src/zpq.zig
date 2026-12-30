//! The `zpq` module: what the CLI, the Lambda, libzpq, WebAssembly and other Zig programs import.
//!
//! `engine` answers queries, `fanout` divides one among several workers, and `frontend` has the words for what was
//! refused. `core` has the formats, types and rules below them, and `io` talks to S3 and Azure.

pub const fanout = @import("fanout.zig");
/// Version and revision. Another program may mean something else by the same query.
pub const program: []const u8 = @import("build_options").program;
/// Whether this program reads SQL (`-Dsql=false` leaves the parser out of the CLI and the Lambda).
pub const has_sql = @import("build_options").enable_sql;

pub const core = struct {
    pub const schema = @import("core/schema.zig");
    pub const thrift = @import("core/thrift.zig");
    pub const consumer = @import("core/consumer/types.zig");
    pub const diag = @import("core/diag.zig");
    pub const remote_url = @import("core/remote_url.zig");
    pub const json_string = @import("core/json_string.zig");
    pub const spawn = @import("core/spawn.zig");
    pub const stack_guard = @import("core/stack_guard.zig");
    pub const limits = @import("core/limits.zig");
    pub const memory = @import("core/memory.zig");
    pub const filter = struct {
        pub const parser = @import("core/filter/parser.zig");
        pub const membership = @import("core/filter/membership.zig");
    };
    pub const expr = struct {
        pub const syntax = @import("core/expr/syntax.zig");
        pub const syntax_json = @import("core/expr/syntax_json.zig");
        pub const parser = @import("core/expr/parser.zig");
        pub const agg = @import("core/expr/aggregate/types.zig");
    };
    pub const system = @import("core/system.zig");
    pub const csv = struct {
        pub const types = @import("core/csv/types.zig");
        pub const plan = @import("core/csv/plan.zig");
    };
    pub const writer = struct {
        pub const fastpath = @import("core/writer/fastpath.zig");
        pub const encoder = @import("core/writer/encoder.zig");
        pub const page_index = @import("core/writer/page_index.zig");
    };
    pub const parquet = struct {
        pub const metadata = @import("core/parquet/metadata.zig");
        pub const schema_tree = @import("core/parquet/schema_tree.zig");
        pub const compression = @import("core/parquet/compression.zig");
        pub const column = @import("core/parquet/column.zig");
        pub const decimal = @import("core/parquet/decimal.zig");
        pub const statistics = @import("core/parquet/statistics.zig");
        pub const bloom = @import("core/parquet/bloom.zig");
        pub const meaning = @import("core/parquet/meaning.zig");
        pub const writer_statistics = @import("core/parquet/writer_statistics.zig");
    };
};

pub const frontend = @import("frontend.zig");
pub const engine = @import("engine/query.zig");
pub const clock = @import("clock.zig");
pub const profile = @import("profile.zig");
pub const profile_summary = @import("profile_summary.zig");
pub const output_publication = @import("output_publication.zig");
pub const local_fs = @import("local_fs.zig");
pub const cpu_level = @import("cpu_level.zig");
pub const test_skip = @import("test_skip.zig");

pub const io = struct {
    pub const tls = @import("io/tls.zig");
    pub const azure_auth = @import("io/azure_auth.zig");
    pub const fake_azure = if (@import("builtin").is_test) @import("io/fake_azure.zig") else struct {};
    pub const fake_s3 = if (@import("builtin").is_test) @import("io/fake_s3.zig") else struct {};
    pub const s3 = @import("io/s3.zig");
    pub const same_object = @import("io/same_object.zig");
    pub const pool = @import("io/pool.zig");
    pub const invoke = @import("io/invoke.zig");
    pub const meta_cache = @import("io/meta_cache.zig");
    pub const retry = @import("io/retry.zig");
};

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}

pub const test_scratch = @import("test_scratch.zig");
