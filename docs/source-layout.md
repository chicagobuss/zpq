# Source layout

Where each part of the engine lives.

```
src/
  zpq.zig                Public surface — exports core.*, engine, frontend, fanout, io.*
  cli/                   zpq binary entry, argument parsing, help text, footer inspect
  lambda/                zpq-lambda binary entry (AWS Lambda bootstrap) and cold-start linker layout
  libzpq/                C ABI shared/static library and Arrow C Stream exporter
  service/               Shared JSON request parser and query handler (Lambda + libzpq)
  engine.zig, engine/    Query execution: input dispatch, staging, windows, joins, grouped pipe, folded answers, row sorts
  fanout.zig             Distributed Lambda fanout coordinator and partial-state merge
  frontend.zig           Shared CLI / in-process SQL path expansion and diagnostics
  frontend/route.zig     Which engine runs a query: `src/engine` or `src/spine`
  wasm.zig               Browser WASI reactor entry point
  profile.zig            Query profiling: per-thread spans, counters, trace export
  profile_summary.zig    Profile summary: phases, wall shares, top chunks
  output_publication.zig Atomic temp-file publication and fsync
  local_fs.zig           Cross-platform local file I/O (Linux, macOS, Windows)
  core/
    schema.zig           Parquet thrift types
    thrift.zig           In-tree thrift reader/writer
    memory.zig           Shared memory ledger (`SharedBudget`, `Charged`) and finalize/lean allowances
    agg_plan.zig         Per-row-group projection, predicate pruning, and stats-only plan
    ndv.zig              Footer and dictionary-union NDV probing (`probeRanges`, `collectRetaining`)
    partagg.zig          Partitioned spilling GROUP BY (`PartAgg`)
    count_certificate.zig  Hot-key count certificates for top-k cuts
    owner_*.zig          Owner-partitioned record/table layouts and cost/result helpers
    consumer/, scan/     Per-row-group scan→consumer protocol, direct hash fold, inline owners, retry loop
    expr/                Typed expression AST, SQL/fragment parsers, stage planner, evaluator
    filter/              Filter AST, parser, pruning, Bloom/dictionary membership, eval
    join/                N:1/SEMI/ANTI lookup joins and blocked Bloom filters (`lookup.zig`), plus general multi-key equi-joins (including M:N duplicate keys) and cross-joins (`hash_join.zig`)
    csv/                 Parallel CSV scanner and type inference
    parquet/             Page/column readers, codecs, encodings, Bloom filters
    writer/              Encoder, fastpath, streaming sink writer, page indexes
  io/
    s3.zig               SigV4 + HTTP/1.1, transport-agnostic
    s3_window.zig        Windowed S3 byte-range reader
    multipart_sink.zig   Streaming S3 multipart upload coordinator
    invoke.zig           AWS Lambda invocation client for fanout
    loop.zig, epoll.zig  In-tree event loop (Linux epoll backend)
    tls.zig              BoringSSL via memory BIOs
    http.zig             HTTP/1.1
    pool.zig             Connection pool
    coalescer.zig        Range coalescer for byte-range fetches
    retry.zig            Backoff and retry policy for S3/HTTP requests
    meta_cache.zig       Footer metadata cache
    device_admission.zig Local device I/O concurrency admission
    local_reader.zig     Gated local reads: pread / io_uring into a windowed buffer
    sigv4.zig            SigV4 signer

tools/check/             Tiered verification runner (`run_tier.sh`) and SQL case suites
tools/serverless/        Lambda lifecycle scripts (aws.sh) and structured-plan protocol spec
tools/zpq-gen/           Parquet fixture generator
docs/                    User guides, contracts, capability findings, measurements, design notes
vendor/
  boring_tls/            Vendored prebuilt-only BoringSSL bindings
  liteparser/, lemon/    In-tree SQL parser and generator
  zstd/, snappy/, lz4/, libdeflate/, mimalloc/   Vendored C compression and allocator libraries
```

## Aggregate scan map (`src/core/scan/execute.zig`)

`runMultiAggregate` runs a retry loop around `prepareAggregate` → `prepareAggregateWithMetas`. `explainAggregate` calls `prepareAggregate` once with `explain = true` (after `joinPaths`).

### 1. Pre-route gating and route order

Before any route runs:
- `joinPaths` strips custom decoders (`rowGroupPaths`: disables `shared_strings`, `integer_records`, `msd_records`, `byte_records`, `private_runs`, `distinct_pairs`, `grouped_distinct_bitmap`, `count_ranked_distinct`, `dense`) when a lookup join sits in the filter, disables `sketch_topk.hot`, and for group-joins also clears `sketch_topk`, `direct_hash_fold`, and `partition_cost`.
- `prepareAggregateWithMetas` settles multi-file schemas (`column_types.settle`), validates and binds (`validateAggregateSchemas`, `bindAggregateQuery`), and if `column_types.widens` is true calls `rowGroupPaths` and disables `ndv_union`.

Routes are then tried in this order (first admitted route answers):

1. **`countRankedDistinct`** (`!explain` only): single column-ref key, `ORDER BY count(*) DESC LIMIT k`, one `count(DISTINCT col)` plus at least one `sum`/`avg`, rescannable inputs, `dense` and `ndv_union` enabled, no `HAVING`/hidden/derived columns, `count_ranked_distinct != .off`. Declines via `error.CountRankedDistinctDeclined`.
2. **Plan, membership, work list**: `agg_plan.Plan.init`, `membership.load` / `nanprobe.load` (when `probesMembership`), and `buildWorkPhase` (splits scalar aggregates across row groups when row groups < requested threads; sizes `n_workers` by `min_bytes_per_worker`).
3. **Forced or last-resort `direct_hash_fold.run`** (`!explain`, `direct_hash_fold == .force` or `.last_resort`).
4. **Early inline owners (`tryEarlyOwners`)**, before dictionary-union probing:
   - `inlineSharedStrings` (`owner_strings.zig`): single dictionary string key into a shared string table (`shared_strings`).
   - `inlineDistinctAnswer` (`scan/owner_distinct.zig`): scalar `count(DISTINCT)` on supported shapes.
   - `inlinePairAnswer` (`owner_pair.zig`): grouped `count(DISTINCT)` (bitmap or string pairs); deferred until step 10 when `pair_after_census` is true (`n_distinct >= 2`, `distinct_pairs == .auto`, and `planAggregate` picks `distinct_census`).
   - `inlineIntegerAnswer` (`owner_integer.zig`, footer bounds): integer-keyed record stream or top-h (`integer_records`); if footer bounds are inconclusive, sets `integer_needs_union` and defers to step 6.
   - `inlineByteTopAnswer`, then `inlineByteAnswer` (`owner_bytes.zig`): byte-keyed top-h / stream (`byte_records`).
5. **Dictionary / NDV probe (`probeAggregateInputs`)**: collects `ndv.probeRanges` (subject to `probe_cap` on gated readers), invokes `dict_probe` and `start_reads.start`, runs `ndv.collectRetaining` (retaining an `agg_dense.Domain` when `dense` and `agg_dense.shapeOk`), optionally re-probes if `unionCanRepartition`, and calls `start_reads.planned`.
6. **Refined `inlineIntegerAnswer`**: runs only if `integer_needs_union` was set; frees `domain` if admitted.
7. **Dense check and `planAggregate`**: checks `dense_supported`, optionally caps `n_workers` via `denseCacheWorkers` (when `parallelism == 0`, unfiltered, no limit, rescannable), checks `dense_profitable` (sampling via `sampledPassShare` when a selective filter might beat dense), and runs `planAggregate`.
8. **Post-probe inline owners**:
   - `inlineSelectedCount` (`owner_packed.zig`): sparse typed identities when dense was not chosen or a limited payload top-k (`payload_top`) applies.
   - `inlinePackedAnswer` (`owner_packed.zig`): packed dictionary-domain owner when `domain != null` and (`readers`, `.sketch`, or `!dense_profitable`).
   - `inlineMsdAnswer` (`owner_bytes.zig`): MSD radix byte groups; ruled out if `msdProbeHeaders` declines, NDV is low (`st.hi < st.rows / 4`), or `msdWorkspace` declines.
9. **Optional filter sample + auto direct hash fold (`tryFold`)**: if `scan_plan.wants_sample`, samples pass share (`sampledPassShare`) and re-runs `planAggregate`. Then `tryFold` calls `direct_hash_fold.selectForAuto` (when `direct_hash_fold == .auto`) and `direct_hash_fold.run` if admitted; an eligible headroom decline marks `.direct_fold_headroom` for the serial last resort.
10. **Deferred `inlinePairAnswer`** (`!explain`): runs if `pair_after_census` was true and post-probe `planAggregate` dropped `distinct_census`.
11. **Established `GroupTable` scan** (dispatched by `decision.strategy` from `planAggregate`):
    - `.scalar`, `.plain_hash`, `.partitioned_hash`: `runWorkers` (with optional `splitRowGroups` sub-RG ranges, `agg_dense.Lanes`, `BlockMerge` when `use_blocks` for order-sensitive aggregates, `PartAgg` when `part_on` or `spill_on`, `PrivateDecode` for private runs, and `DistinctPairs` when `pairs_call != null`).
    - `.first_keys`: `firstAppearanceCut`.
    - `.sketch`: `certifiedTopK` (`hotCertificate` → count sketch with optional fused `Census` and optional computed-key `EarlyBail` → `identityBoundPlan` / `certifiedResidual` → ordinary plain-hash fallback). When `EarlyBail` stops the count pass, only that post-stop plain pass lazily initializes `PartAgg` (`BailSpill`); on `ExceededMemoryBudget` it frees tables and `PartAgg` and recurses with `bail_check_rows = 0` and `bail_spill = null`.

Note on `explain`: `explainAggregate` skips `countRankedDistinct` and forced/last-resort `direct_hash_fold`, returns `AggregateExplanation` right before `GroupTable` setup, and does not allocate worker tables or run scans.

### 2. Refusals, retries, and state lifetime

`runMultiAggregate` classifies any scan error with `StopReason.of`:
- **Structural declines (`afterDecline`)** — never retry if `!allRescannable(attempt.inputs)`:
  - `LatePlainPage`, `KeyTooWide`, `RecordsPastFooter`, `BitmapDomainDeclined`, `RetainedEncodingUnsupported`, `RetainedOwnershipViolation` → `withoutOwner` disables the armed `Owner` (restoring `args.parallelism` for `shared_strings` and `integer_records`).
  - `LaneOverflow` → `direct_fold_wide = true`; `DirectFoldFallback` → `direct_hash_fold = .off`; `GroupSinkDeclined` → `group_sink = null`; `CompactTieOverflow` → `compact_pairs = false`; `CountRankedDistinctDeclined` → `count_ranked_distinct = .off`; `CensusDistinctHandoff` → `sketch_topk = null` and marks `census_handed_off`.
- **Memory refusals (`narrowed`, on `error.ExceededMemoryBudget`)** — never retry if `scalar_union` is already set or inputs are not rescannable; checked in order:
  1. `direct_fold_serial`: first refusal uses `chain.estimate_restart_used` for a serial estimate restart; next turns `direct_hash_fold = .off`.
  2. `direct_hash_fold` (or `direct_hash_fold == .last_resort` → stop): turns `direct_hash_fold = .off`.
  3. `ordered_parts`: sets `ordered_parts = false` (single merged block table at same parallelism).
  4. `Owner.armed(taken)`: `grouped_distinct_strings` → `serial_string_pairs = true`; `shared_strings` on `decode_memory` with `parallelism != 1` → one `estimate_restart_used` serial retry; `integer_records` on `decode_memory` with `parallelism != 1` → `parallelism = 1`; otherwise `withoutOwner`.
  5. `private_runs`: sets `private_runs = false`.
  6. Unconditionally clears `plain_rules = false` and `sketch_topk.bail_check_rows = 0` so no rerun trades a cut for a plain table or early-bails again:
     - `plain_rule` (set by cost-rule plain grouping, `!dense_profitable`, or a successful early bail): returns immediately to run the cut.
     - Any of `dense`, `spill`, `pairs`, `partitioned`: disables whichever were taken, keeping parallelism.
     - `row_group_sets`: sets `parallelism = 1` and `scalar_union = true`.
     - `decode_memory` or `distinct_sets` at `parallelism == 1` with `!chain.lean_tried`: sets `chain.lean_tried = true`, `decode_limit = min(l, lean_decode / 2)`, `charge_decode = false`.
     - `decode_memory` without `merge_memory` at `parallelism > 1` with `!chain.decode_tightened`: sets `chain.decode_tightened = true`, `decode_limit = max(1, l / 4)` at full parallelism so row groups slice.
     - `worker_tables` or `one_decoder`: if `worker_tables && partitions_fit && !chain.parts_tried`, sets `chain.parts_tried = true` and `partagg = true`; else if `may_fit || one_decoder`, drops to `parallelism = 1` and restores `partagg = args.partagg` and `decode_limit = args.decode_limit`.
     - Last resort: if `chain.direct_fold_headroom && direct_hash_fold != .off && !chain.estimate_restart_used`, runs serial `direct_hash_fold = .last_resort` with `charge_decode` and `decode_limit` restored from `args`.

State across attempts:
- **Carried over**: `RetryOptions.over(attempt)` (disabled paths/knobs), `Chain` latches (`parts_tried`, `lean_tried`, `decode_tightened`, `estimate_restart_used`, `direct_fold_headroom`), sticky `may_fit` (from `.one_table_may_fit`), `census_handed_off`.
- **Reset each attempt**: `taken` (`EnumSet(FastPath)`), `merge_memory` (`Charged`), group-join accumulator (`j.group.reset()`), reader state via `rewindInputs` (abandons reader windows once; later attempts read mappings), heap slack via `core_memory.trimHeap()`, and all tables/regions/domains/`PartAgg` via `defer`/`errdefer`.
- **Must stay scoped to one attempt (never leak)**:
  - `BailSpill` / `PartAgg` inside `certifiedTopK`: armed only inside the early-stop plain pass and freed + detached (`w.part = null`, `w.local = .{}`) on refusal so ordinary sketch fallback never runs through `PartAgg`.
  - `bail_buf` inside `certifiedTopK`: freed right after detaching `s.bail = null` so ranking and fallback keep the full budget.
  - Tightened `decode_limit` (`l / 4`) and forced `partagg = true`: restored to `args.decode_limit` / `args.partagg` on serial fallback.
  - `group_budget.block = 1` / `exact_sets = true` and `group_budget.limit += finalize_allowance`: scoped with `defer` to the single attempt or finalize section.

### 3. Memory limits and exit checks

Which limit applies where:
- **Query ledger (`args.ledger`, or local `own_budget` with `args.max_memory`)**: caps group tables, `PartAgg` runs/partitions, dense lanes/domain, distinct sets, `bail_buf`, `merge_memory` (merge maps/lists/scratch), and surviving `answer_charge`. Speculative grant size is `SharedBudget.blockFor(...)`, tightened to `block = 1` and `exact_sets = true` on the final serial `lean_decode` distinct attempt.
- **Decode slicing budget (`args.decode_limit` → `consumer.DecodeBudget`)**: compared against `decodeEstimateWithKeys` (`core/consumer/budget.zig`) to decide whole row group vs sliced windows; quartered once on parallel `decode_memory` refusal, restored at `-j 1`, and capped at `lean_decode / 2` on the lean serial attempt.
- **Worker decode ledger (`w.ledger`)**: `private_decode.workers[wi]` (prepaid floor for private runs), else `args.ledger` when `charge_decode` is true, else `lean_budget` (`core_memory.lean_decode`, separate from the query ledger on the final serial pass).
- **Finalize allowance (`core_memory.finalize_allowance`)**: temporarily added to `group_budget.limit` after regions are released so merging and building a small answer beside live tables does not refuse what fit the scan.
- **Non-rescannable diagnostic reserve (`FailureProbe.reserveStream`)**: reserves `streamProbeBytes` on `group_budget` before workers start so decode errors on unrescannable streams can still diagnose.
- **Reader probe cap (`args.probe_cap` or `ndv.probeCap(args.max_memory)`)**: bounds dictionary bytes probed ahead of gated readers.

Checked before anything leaves the scan:
- **Region release**: `releaseRegionsParallel` and `private_decode.release` run before merge whenever `!args.leave_regions`, `args.ledger != null`, or `private_decode.held > 0`.
- **Worker failure check**: `firstWorkerFailure` runs before merge; on `ExceededMemoryBudget` it records `.decode_memory` and `.one_table_may_fit` (`holdCopies` or `oneWorkerCuts`), and sets the decode failure site.
- **Upfront answer charge**: `answerBytesParallel` + `denseStringBytes` + `winnerStringBytes` (plus optional `result_width` padding, dropped before refusing) is drawn via `group_budget.drawExact` before building `AggOutput`; refusal marks `.merge_memory`.
- **Downstream encoding headroom**: for typed answers with `leave_tables`, if `group_budget.available() < answer_charge * 3`, `leave_tables` is cleared and tables/dense lanes are freed before returning.
- **Decode diagnostics**: `prepareAggregate` calls `consumer.resolveDecodeFailure` whenever a decode error escapes.
- **Retry balance**: after every failed attempt unwinds in `runMultiAggregate`, `std.debug.assert(l.used.load(.monotonic) == ledger_before)` enforces zero leaked credit before the next attempt starts.
