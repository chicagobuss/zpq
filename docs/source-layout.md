# Source layout

Where each part of the engine lives.

```
src/
  zpq.zig                Public surface — exports core.*, engine, frontend, fanout, io.*
  cli/                   zpq binary entry, argument parsing, help text, footer inspect
  lambda/                zpq-lambda binary entry (AWS Lambda bootstrap) and cold-start linker layout
  libzpq/                C ABI shared/static library and Arrow C Stream exporter
  service/               Shared JSON request parser and query handler (Lambda + libzpq)
  engine.zig, engine/    Query execution: input dispatch, staging, windows, joins, fanout, row sorts
  frontend.zig           Shared CLI / in-process SQL path expansion and diagnostics
  wasm.zig               Browser WASI reactor entry point
  profile.zig            Query profiling: per-thread spans, counters, trace export
  profile_summary.zig    Profile summary: phases, wall shares, top chunks
  output_publication.zig Atomic temp-file publication and fsync
  local_fs.zig           Cross-platform local file I/O (Linux, macOS, Windows)
  core/
    schema.zig           Parquet thrift types
    thrift.zig           In-tree thrift reader/writer
    consumer/, scan/     Per-row-group scan→consumer protocol, direct hash fold, owner partitions
    expr/                Typed expression AST, SQL/fragment parsers, stage planner, evaluator
    filter/              Filter AST, parser, pruning, Bloom/dictionary membership, eval
    join/                N:1 join lookup tables and blocked Bloom probe filters
    csv/                 Parallel CSV scanner and type inference
    parquet/             Page/column readers, codecs, encodings, Bloom filters
    writer/              Encoder, fastpath, streaming sink writer, page indexes
  io/
    s3.zig               SigV4 + HTTP/1.1, transport-agnostic
    multipart_sink.zig   Streaming S3 multipart upload coordinator
    loop.zig, epoll.zig  In-tree event loop (Linux epoll backend)
    tls.zig              BoringSSL via memory BIOs
    http.zig             HTTP/1.1
    pool.zig             Connection pool
    coalescer.zig        Range coalescer for byte-range fetches
    local_reader.zig     Gated local reads: pread / io_uring into a windowed buffer
    sigv4.zig            SigV4 signer

tools/serverless/        Lambda lifecycle scripts (aws.sh) and structured-plan protocol spec
docs/                    User guides, contracts, capability findings, measurements, design notes
vendor/
  boring_tls/            Vendored prebuilt-only BoringSSL bindings
  liteparser/, lemon/    In-tree SQL parser and generator
  zstd/, snappy/, lz4/, libdeflate/, mimalloc/   Vendored C compression and allocator libraries
```
