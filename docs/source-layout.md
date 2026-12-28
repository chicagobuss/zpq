# Source layout

Where each part of the engine lives.

```
src/
  zpq.zig                Public surface — exports core.*, engine, frontend, fanout, io.*
  cli/                   zpq binary entry, argument parsing, help text, footer inspect
  lambda/                zpq-lambda binary entry (AWS Lambda bootstrap) and cold-start linker layout
  libzpq/                C ABI shared/static library and Arrow C Stream exporter
  engine/                The query engine: SQL to an answer. See "How a query runs" below
  service/               JSON requests of the Lambda and libzpq (`handler.zig`), answered by the engine (`answer.zig`);
                         what a coordinator of 0.6 asks a worker (`worker.zig`)
  core/                  Parquet and CSV formats, codecs, expressions' syntax, statistics rules, memory ledger
  engine.zig             Root of a build and test step that compiles the engine without the CLI, not the way into it
  fanout.zig             `zpq fanout` and the Lambda's `fanout` operation: endpoints, credentials, memory limit
  coordinator.zig        Fan-out: sends each worker its share, puts their groups together and finishes the query
  fanout_split.zig       How many workers a fan-out uses, and which row groups each gets
  frontend.zig           Shared CLI / in-process SQL path expansion and diagnostics
  wasm.zig               What a browser calls (WASI reactor): one query over a Parquet file in memory
  wasm_query.zig         That query: its limits and its answer
  wasm_heap.zig, wasm_lock.zig   The WebAssembly build's allocator, and its lock
  cpu_level.zig          Startup check of the x86-64-v3 builds: a CPU without a needed feature gets a message
  clock.zig              Clocks for code that has no `Io`
  profile.zig            Query profiling: per-thread spans, counters, trace export
  profile_summary.zig    Profile summary: phases, wall shares, requests, row groups skipped
  output_publication.zig Atomic temp-file publication and fsync
  local_fs.zig           Cross-platform local file I/O (Linux, macOS, Windows)
  io/                    S3/Azure HTTP, SigV4, connection pool, multipart/block uploads, caching

tools/check/             Tiered verification runner (`run_tier.sh`) and SQL case suites
tools/serverless/        Lambda lifecycle scripts (aws.sh) and structured-plan protocol spec
tools/zpq-gen            Parquet fixture generator script
docs/                    User guides, contracts, capability findings, measurements
vendor/
  boring_tls/            BoringSSL bindings (prebuilt archives for release CLI/Lambda; source builds for libzpq/test-core)
  liteparser/, lemon/    In-tree SQL parser and generator
  zstd/, snappy/, lz4/, libdeflate/, mimalloc/   Vendored C compression and allocator libraries
```

## How a query runs (`src/engine/`)

Every query goes the same way, whether it comes as SQL or as flags, from the command line, the Lambda or libzpq.
`query.zig` is the way in:

1. **What it means.** `meaning/admit.zig` parses the text, `meaning/flags.zig` makes the same tree from flags, and
   `meaning/bind.zig` turns the tree into a `Bound`: typed columns, operations and rules, and nothing about how they
   run. The files' schemas come from `read/describe.zig`. Expressions become programs (`meaning/programs.zig`), and a
   step only evaluates them, by id.
2. **What is known before reading.** `read/learn.zig` keeps the footer entries of the columns that the query reads.
   `meaning/joins.zig` orders the joins, `meaning/semi_joins.zig` places `IN` and `EXISTS`, `meaning/told.zig` answers
   totals from trusted footers, and `meaning/last_rows.zig` finds the columns that only the last rows need.
3. **How it runs.** `choose.zig` makes a `Plan` from the `Bound`, and it alone decides that. A plan is a list of
   attempts, an attempt a list of phases that run one after another. A phase reads its input into one step that keeps
   what it is given: groups, a join's table, sorted rows, or the output. `orders.zig` gives an arm other orders for its
   joins. Once their tables are held the driver begins with the cheapest, and each worker may change to another between
   two tiles.
4. **Running it.** `drive.zig` starts all threads, lends all memory, tries again and publishes. Each worker takes the
   next segment of the input, pushes its tiles (blocks of rows, by column) through the steps, and tells them when the
   segment has ended.

Two files beside `query.zig` have uses of their own. `partial.zig` divides a query that several workers answer
together: each groups its share of the rows, and the coordinator puts the groups together and does the rest.
`update.zig` is `UPDATE`, which rewrites only the data pages that hold matching rows.

`contract.zig` has the types that these parts share: `Bound`, `Plan`, `Tile`, `Step`, `Reader`, `Sink`. It imports none
of them. Who may import whom is in `tools/check/import_order.zig`, and every build checks it.

| Folder | What is in it | Where to begin |
|---|---|---|
| `meaning/` | SQL and flags to a `Bound`; expressions and how they are evaluated | `bind.zig`, `programs.zig`, `eval_table.zig` |
| `read/` | Parquet and CSV as tiles, from local files, S3 and Azure; what statistics, page indexes and Bloom filters rule out | `describe.zig`, `parquet.zig`, `remote.zig`, `csv.zig` |
| `work/` | The steps: filter and SELECT list, GROUP BY, joins, sorts, windows, LIMIT | `../work.zig` (which file does which step), `group.zig`, `join.zig`, `top_n.zig`, `full_sort.zig` |
| `output/` | Rows as Parquet, CSV, JSON, JSONL and Arrow | `text.zig`, `parquet.zig`, `arrow.zig` |

### When something fails

- **A plan names its ways out beforehand.** Each attempt says which one follows if its memory runs out, or if something
  that it relied on turns out not to hold, such as what a footer says. The next attempt starts from the first row. If rows
  are out already that nobody can take back, it writes only those after them. That is allowed only if the plan promises
  the same rows again and every input is still at the same version. Where an input has no exact version, the sink gets
  all rows again and compares those that are out (`output/recheck.zig`).
- **Later attempts need less.** The first runs at full speed, and the last ones with one worker and the smallest pieces,
  so what they need is the same every time. If the last one doesn't fit either, the query is refused with the step that
  asked for more.
- **Incorrect data is never a reason to try again.** It is reported with its file, row group and column.

### Memory

One budget (`core/ledger.zig`) stands for the whole query: footers, plans, decoded pages, tables, rows, fetched bytes
and encoded output draw from it before they are allocated. The driver lends each worker its part and takes it back at the
end of an attempt. What the budget leaves out is listed under `--max-memory` in [SQL support](capabilities.md).

### Tests

A file's tests are at its end or beside it in `*_tests.zig`. `shapes.zig` hands a step the same rows in every form
that tiles can take, and `once_tests.zig` runs the same query with several numbers of workers and memory limits.
