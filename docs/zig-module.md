# Using zpq as a Zig module

Running zpq queries from a Zig program. The C library is [libzpq.md](libzpq.md).

```zig
// build.zig.zon
.zpq = .{ .url = "...", .hash = "..." },

// build.zig
const zpq = b.dependency("zpq", .{ .target = target, .optimize = optimize })
    .module("zpq");
exe.root_module.addImport("zpq", zpq);
```

The module is what the CLI is built on. It brings its C code along: the SQL parser, the codecs, and BoringSSL from the
pinned prebuilts.

## A query

[examples/query.zig](../examples/query.zig) runs one query and prints its rows. From a checkout:

```sh
zig build example -- "SELECT count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet'"
```

Its core:

```zig
var diag: zpq.core.diag.Diag = .{};
var query: zpq.spine.Query = undefined;
try query.init(gpa, sql, .{ .workers = 4, .memory = 1 << 30 }, null, &diag);
defer query.deinit();
var lines = zpq.spine.jsonl.Sink.init(query.schema(), writer, &diag);
_ = try query.runInto(gpa, lines.sink(), false);
```

- `init` parses and plans the query, and reads the footers of its files. The query must not move until `deinit`, and can
  run more than once.
- `memory` is the query's limit in bytes, like `--max-memory`. Without it there is none. The allocator must be safe to use
  from several threads if `workers` is more than 1.
- The `null` is the way to files on S3 and other servers: a `zpq.spine.Transport`. Without it a query reads local files.
  `query.initMemory` reads files that are already in memory.
- There is a sink for each format: `jsonl`, `json`, `csv`, `parquet` and `arrow`.
- After an error, `diag` says which column or file it was about, and `zpq.frontend.failureMessage(err)` gives the CLI's
  sentence.

## What else is in it

`core` has the parts below a query (schema, Thrift, codecs, filters, the Parquet writer), and `io` has S3, SigV4, TLS and
the local reader. `zpq fanout` and `zpq-lambda` use `spine` by default in 0.7.0; `engine` remains only for legacy
worker operations, requests with top-level `row_groups` or `plan`, and `UPDATE`.

None of this is a stable interface yet: names and signatures can change with every release. [libzpq](libzpq.md) is stable.
