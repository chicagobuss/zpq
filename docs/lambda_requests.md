# Lambda request format

`zpq-lambda` takes one JSON object per invocation (`src/service/request.zig`). It maps onto the same query options as
the CLI flags of the same name. [libzpq](libzpq.md) takes the same requests, and `sql` works the same in both.

A coordinator of zpq 0.6 can use these workers: `prepare_aggregate`, `plan`, `partial_aggregate` and its two forms with
a `join` take and answer what they did in 0.6. With a `join`, the counts of files, rows and bytes include the joined
tables now.

| Field | Type | Meaning |
|-------|------|---------|
| `sql` | string | One SQL statement, as `--query`. It names its inputs itself, and excludes the fields that say what to read, compute or write ([libzpq.md](libzpq.md) lists them). |
| `inputs` | array of strings | Input URLs, read as one table. |
| `s3_url` | string | One input; used only when `inputs` is absent. |
| `filter` | string | As `--filter`. |
| `columns` | array of strings | As `--columns`, one name per entry; see below. |
| `select` | string | As `--select`. |
| `aggregate` | string | As `--aggregate`. |
| `group_by` | string | As `--group-by`. |
| `column_order` | string | As `--column-order`. Without `group_by` it changes nothing. |
| `output_url` | string | Write rows, aggregates or groups here, as `-o`. Not with `plan` (`bad_request`/`AggregateOutputUrlConflict`), `sql` (`bad_json`/`ConflictingSqlFields`), non-query operations (`bad_json`/`ConflictingPlanFields`), or an Arrow stream (`bad_request`/`ArrowOutputUrlConflict`). |
| `output_codec` | string | `snappy`, `zstd`, `gzip`, `lz4`/`lz4_raw` or `uncompressed`, in upper or lower case; anything else is `bad_json`/`BadOutputCodec`. Absent: as `-o` without `--codec`. |
| `parquet_version` | string | As `--parquet-version`: `v1` or `v2`; anything else is `bad_json`/`BadParquetVersion`. Absent: `v2`. |
| `compress_priority` | string | As `--compress-priority`: `size` or `speed`; anything else is `bad_json`/`BadCompressPriority`. Absent: `size`. |
| `scan_all`, `trust_stats` | boolean | As `--scan-all` (what zpq skips on the word of a file's metadata, it skips by default and not with this), `--trust-stats` (which also reads a float chunk's missing NaN count as zero when pruning, and trusts plausible statistics, never impossible ones). |
| `ordered` | boolean | Accepted for old requests, and changes nothing (`false` was `--unordered` in 0.6). |
| `parallelism` | non-negative integer | Worker count (`0` chooses automatically). |
| `cache` | boolean | Accepted for old requests, and changes nothing (local reads always use the page cache). |
| `max_memory` | positive number, or size string (`"512MB"`) | As `--max-memory`, bounding decoded row groups, tables, sorts, upload buffers, and decoded structured plans (a plan exceeding the budget is refused as `ExceededMemoryBudget`; see [capabilities.md](capabilities.md)). The remote read-ahead window is `max(1 MiB, max(M/4, min(M/2, 64 MiB)))` (window plus tiles capped at 3/4 of M). Defaults to three quarters of the function's memory (with warm cache capped at `min(256 MiB, available / 16)`). |
| `max_result_bytes` | positive integer | Cap on the size of the response: an inline JSON or Arrow answer, or what a request with `output_url` returns. A write whose response would be larger fails with `ResultTooLarge` before its file gets its name, so an earlier file of that name stays. In `libzpq` it defaults to `max(max_memory, 1 GiB)`; see [libzpq.md](libzpq.md). |
| `budget_wait_ms` | non-negative integer | In `libzpq`, how long to wait for the context's memory reservation before returning `budget`/`WaitTimeout`, or `budget`/`StreamsHoldMemory` if [open Arrow streams](libzpq.md#memory-for-streams) hold it. |
| `plan_version`, `plan` | integer (`1`), object | The plan that `prepare_aggregate` answered, sent to each worker by a coordinator of zpq 0.6 (`tools/serverless/PLAN-V1.md`). Cannot be combined with text query fields. |
| `profile` | boolean | Add a profile summary to the response, as `--profile-summary=json`. |
| `profile_url` | string | Also upload the full profile trace to this S3 or Azure Blob URL, as `--profile`. For a local path, the answer comes with `BadProfileUrl` in `profile_trace`, and no trace is written. Implies `profile`. It can be neither an input nor `output_url` (`bad_request`/`ProfileUrlConflict`), and a request for neither rows nor groups can't have it (`NothingToProfile`). `prepare_aggregate` and `capabilities` pass over it. |
| `fsync` | bool | Sync local output data before rename, on by default; `false` opts out. No effect on remote output. |
| `bloom_filters_enabled` | bool | Automatic dictionary filters, on by default; `false` disables creation. Explicit `bloom_filters` still apply. |
| `bloom_filters` | array of strings | As `--bloom-filter`, one `"col"` or `"col:fpp"` per entry; only with `output_url`, and not with `aggregate` or `group_by` (`BloomFilterNeedsRows`). |
| `row_group_size` | positive integer | As `--row-group-size`: rows per re-encoded output row group (default 131072). |
| `row_group_bytes` | positive integer, or size string | As `--row-group-bytes`: uncompressed bytes per re-encoded output row group (default 64MB); JSON floats are refused. A `max_memory` the request names caps it at a sixteenth of that. |
| `row_groups` | array, one per input, of `[start, end]`, `[start, end, of]` or `null` | Read only row groups `start` up to but not including `end` of that input, or that fraction of them; `null` reads every row group. See below. |

A `columns` entry is one name, commas included; entries are trimmed, and empty entries or an empty array mean no
projection. Every field may be `null`, which means absent. Unknown fields are ignored; the parser skips them
without building them, so they cost no memory. With `output_url` the response is the write summary (for rows,
aggregates or groups); otherwise with `aggregate` or `group_by` it is the aggregate JSON.

An ordinary query, which has no `operation`, has to ask for something: groups or totals (`aggregate`, `group_by`), a
query (`sql`), or a file to write (`output_url`). With an input alone, or with a `filter` or `columns` next to it, it is
refused as `bad_request`/`NoOperation`, and `"message"` says what to add. No input is opened for that. Without
`inputs`, `s3_url` or `sql` the refusal is `bad_json`/`MissingField`. The operations for workers and coordinators need
other fields, as described with each. A body that isn't a JSON object, such as the bytes of a file, gets
`bad_json`/`NotAnObject`.

### Splitting a file across workers

`row_groups` lets a coordinator give each worker a contiguous slice of an input's row groups, numbered from 0 in
footer order, for example `{"inputs":["s3://b/f.parquet"],"row_groups":[[8,16]],"aggregate":"..."}`. The array has
one entry per input; `[k, k]` is an empty slice (the aggregates of no rows: counts 0, the rest `null`).

`[start, end, of]` is a fraction of the input: with n row groups in its footer, the worker reads row groups
`floor(start·n/of)` up to but not including `floor(end·n/of)`. Workers given adjacent fractions of one input (`[0, 1,
3]`, `[1, 2, 3]`, `[2, 3, 3]`) compute their shared boundaries from the same n, so together they read every row group
once whatever n is, and the coordinator need not know it.

The ranges are checked twice: one that is not two non-negative integers with `start <= end` (or three with also
`0 < of` and `end <= of`), or an array whose length is not the number of inputs, is `bad_json`/`BadFieldType`
naming `row_groups`; an `end` past the input's row groups is `engine`/`RowGroupOutOfRange` naming the input.

A CSV file has no row groups: whatever its entry says, all of it is read. So give it to one worker only.
The field cannot be combined with `sql`. Statistics pruning,
Bloom filters and the response's `rows_in`/`row_groups_in` all see only the slice. `zpq fanout`
splits inputs this way and merges the answers.

### Worker traces

`prepare_partial` and `partial` return their answers inline and refuse `output_url`. If you send worker requests
directly, give each `profile_url` a unique destination outside every input path and glob in the query.
A worker can check only the files it reads, so its trace could overwrite another worker's input.

### Partial aggregates for a fan-out coordinator

`{"operation":"partial_aggregate","plan_version":1,"partial":{...}}` runs one worker's share of a fanned-out
aggregate. `partial` holds `inputs`, `row_groups`, `aggregate`, and optionally `group_by` and `filter`, and those
fields are refused anywhere else in the request (as are `sql`, `plan`, `select`, `columns`, `column_order` and
`output_url`, in or out of it); the other fields (`trust_stats`, `max_memory`, ...) stay at the top level. A worker
from before this operation finds no `inputs`, `s3_url` or `sql` outside `partial`, so it refuses the request
(`MissingField`, or `BadFieldType` naming `operation`) before it opens an input.

The worker prepares the aggregate itself, as `prepare_aggregate` does: aggregate `i` answers as `_a{i}` (an AVG as its
`{"sum", "count"}` state) and group key `i` as `_g{i}`, and an aggregate whose partials do not merge is refused while
parsing. The answer is the aggregate response plus:

| Field | Meaning |
|-------|---------|
| `partial_version` | `1`, as in zpq 0.6. |
| `schema_fingerprint` | 32 hex digits: the first 16 bytes of SHA-256 over the inputs' schema as the aggregate's schema check compares inputs (element count, nesting, names in lower case, DECIMAL scale), and over the units of `group_by` keys that are a TIME or TIMESTAMP, since an answer has these as the numbers that the file stores. A coordinator puts only parts with the same one together. |
| `plan_digest` | 32 hex digits: the first 16 bytes of SHA-256 over the plan's JSON. |
| `aggregates`, `groups` | As in the `prepare_aggregate` response: each aggregate's merge function and output name, and the group output names. |

`{"operation":"capabilities"}` answers `structured_plan_versions: [1]`, `prepare_aggregate_version: 1`,
`partial_aggregate_version: 1`, `partial_join_aggregate_version: 1`, `replicated_join_max_bytes`,
`aligned_join_version`, `part_version`, and `sql` (boolean). Builds compiled with `-Dsql=false` report `"sql": false`
and refuse `sql` requests and SQL fan-out parts with `SqlNotCompiledIn` before opening any file. The coordinator
protocol is in `tools/serverless/PLAN-V1.md`.

## Responses

Every response is one JSON object. Durations are whole milliseconds; `pool`, `wall_ms` and `worker_ms` describe this invocation only.

Every field below is always there. `cols_stat_pruned` and all fields of `membership` except `bloom_pruned` and
`dict_pruned` are always 0, and the two `_stopped` flags are `false`.

**SQL** (`sql` set): `ok`, and `ndjson`, the rows as the CLI prints them, in one string. With DECIMAL columns also
`decimal`, their names. `sql` cannot be paired with `output_url` (`bad_json`/`ConflictingSqlFields`).
The Lambda handler caps responses at `5,934,464` bytes (6 MB minus 64 KiB envelope; the runtime POST limit is `6,291,556` bytes)
and answers `result_too_large` past that. Write a larger result to a file instead: `output_url` with `select`,
`aggregate` or `group_by`.

**Aggregate** (`aggregate` or `group_by` set):

| Field | Meaning |
|-------|---------|
| `ok` | `true`. |
| `files_in`, `rows_in`, `bytes_in` | Inputs read, their rows, and the bytes fetched or mapped. |
| `rows_scanned`, `rows_matched` | Rows in the row groups read (not pruned), and of those the rows the filter kept, which the aggregates fold. |
| `row_groups_in`, `row_groups_pruned`, `row_groups_full_match`, `cols_stat_pruned` | Row groups seen, skipped by statistics, known to match the filter whole; columns answered from statistics. A group the query never reached, because a LIMIT or a top-N cut stopped the read, is not counted as pruned. |
| `agg` | The answer: an object of alias → value, or with `group_by` an array of such objects, one per group. |
| `total_ms` | Time inside the handler. |
| `wall_ms` | Wall-clock phases in ms: `open`, `parse`, `scan`, `footer`. |
| `worker_ms` | Each scan step summed over the workers, in ms: `decode`, `filter`, `fold`, `encode` (0), `sink`. With N workers a step can reach N times `total_ms`. |
| `membership` | Bloom filter and dictionary pruning, below. |
| `pool` | Connection pool counters, below. |

**Write** (`output_url` set): `ok`, `output` (the URL, escaped), `files_in`, `rows_in`, `rows_scanned`,
`rows_matched` (input rows that matched the filter; equal to rows written when not aggregating or grouping),
`bytes_in`, `bytes_out`, `row_groups_in`, `row_groups_kept`, `total_ms`; `wall_ms` with `open`, `parse`, `scan`,
`footer`, `mp_await`, `mp_complete`; `worker_ms` with `decode`, `filter`, `fold` (0 for row writes), `encode`,
`sink`, summed over the workers; `meta_cache` with the
container's cumulative footer-cache counters `hits`, `misses`, `revalidations`, `invalidations`, `inserts`,
`evictions`; `membership`; and `pool`.

**`membership`** (both responses), for row groups an `=` or `IN` filter ruled out beyond their statistics (they are
also counted in `row_groups_pruned`):

| Field | Meaning |
|-------|---------|
| `bloom_pruned`, `dict_pruned` | Row groups a Bloom filter, or failing that a fully dictionary-encoded chunk's dictionary, proved free of every literal. |
| `filters`, `dictionaries` | Filters and dictionaries probed. |
| `requests`, `bytes` | S3 requests made, and bytes fetched over HTTP, to read them (0 for local files, for filters the warm cache held, and for bytes copied from the retained suffix). |
| `suffix_bytes` | Bytes of those filters and dictionaries copied from the retained suffix rather than fetched. |
| `bloom_stopped`, `dict_stopped` | The first eight row groups probed pruned too few to pay for reading the rest of that kind. |
| `request_kb` | A request's fixed cost, as the KiB a connection moves meanwhile, that the last read plan assumed (S3 only). |
| `us` | Time spent, in microseconds. |

**`pool`** (both responses), for the sandbox's S3 connection pool during this invocation. On a cold invocation, the
intended pattern, the pool starts empty: `reuses` counts only connections reused within this invocation,
`idle_evictions` is 0, and the `meta_cache` counters cover only this invocation. Idle evictions, stale retries and
cache hits from earlier invocations appear only when Lambda reuses a sandbox, which zpq handles but does not rely on.

| Field | Meaning |
|-------|---------|
| `acquires`, `opens`, `reuses`, `discards` | Connections taken from the pool; of those, newly opened or reused idle ones; connections closed after a failure. |
| `idle_evictions` | Idle connections closed unused because they had been idle more than 4 s (counted across a frozen sandbox). |
| `stale_retries` | Requests retried at once on a new connection after a reused one turned out dead. |
| `backoff_retries` | Requests retried after a backoff: throttling, server errors, connect failures. |
| `max_idle_ms` | The longest any idle connection had waited when a request looked at it. |
| `acquire_wait_ms`, `acquire_lock_ms` | Time spent waiting for a connection permit, and holding the pool lock. |

**`profile`** (every response to a query, when the request set `profile` or `profile_url`): the profile summary
described in [profiling.md](profiling.md), as one object: `total_ns`, `idle_ns`, `threads`, `events`, `dropped`,
`event_cap`; `cpu` (this run's `user_ns`, `sys_ns`, `minor_faults`, `major_faults`; `peak_rss`, this invocation's peak
resident memory, `start_rss`, the resident memory when it began, and `peak_rss_scope`, how it was measured: `run`,
`sampled` or `process`, see [profiling.md](profiling.md); `ledger_peak`, the most the query's memory ledger held at
once, and `ledger_limit`, its limit, if it has one); `meta` (`zpq_version`, `build_mode`, `target`, `cpu_count`,
`parallelism`, `memory_bytes`, `on_lambda`, `lambda_memory_mb`, `start_unix_s`, `query`, the request cut to 512 bytes,
and once connections were opened ahead of the first request, `s3_preconnect_ns` and `s3_preconnect_opened`);
`phases` (per phase: `wall_ns`, `busy_ns`, `share_ns`, `alone_ns`, `spans`); `io`, if something went to S3 or Azure Blob
(`gets`, `puts`, `bytes`, `ttfb_ns`, `body_ns`, `acquire_ns`, `reused`, `retries`, `errors`, `ranges`, `merged`,
`fetch_jobs`, `peak_in_flight`, `peak_bytes_in_flight`); `prune`, if row groups were looked at (`row_groups`, `skipped`,
`full_match`, `dict_pruned`); `workers`, if there were any (`count`, `user_ns`, `sys_ns`, `minor_faults`); and `engine`,
the time per stage (`parse_ns`, `decode_ns`, `decode_wall_ns`, `eval_ns`, `agg_ns`, `encode_ns`). Times are nanoseconds.
The summary stays a few KB however large the query is, far under Lambda's 6 MB response limit. The trace itself is never
in the response.

**`profile_trace`** (when the request set `profile_url`): `{"url": U, "bytes": N, "omitted_events": K}` after uploading
the Chrome trace to `U` (an S3 or Azure Blob URL; inline SAS tokens are redacted from `url`) with one PUT over the
invocation's connection pool, or `{"url": U, "error": E}` when the upload failed (`E` is `BadProfileUrl` for an
unsupported URL). Nothing is uploaded, and `E` is `InputsUnknown`,
if the query fails before all of its files are known, since `U` could be one of them. The trace is cut at 1/16 of the memory budget
(1 to 256 MiB); `K` counts the events left out. A failed upload does not fail the query, and neither does a summary that
cannot be made: `profile` is then `{"error": E}`. If the answer has no room for the summary under `max_result_bytes`, or
under the Lambda response cap, it comes without: `"profile_omitted": true` says so. A trace is only uploaded if
there is room for `profile_trace`. The trace holds the full remote path of every input (with SAS tokens redacted), the
column names and the request body; see [What a profile contains](profiling.md#what-a-profile-contains).

Profiling a request costs its own time (a few hundred microseconds to start the RSS sampler and summarize, and the
spans themselves; see [profiling.md](profiling.md)). A request without `profile` pays nothing for it.

### Multipart writes whose answer is lost

A write of 8 MiB or more goes through S3 multipart upload (or Azure uncommitted blocks). On S3, if the
`CreateMultipartUpload` answer is lost, zpq does not list or guess unknown upload IDs to abort (so concurrent writers to
the same key are never disturbed); it fails with the network/timeout error and warns that an open upload may remain
for the key. If the `CompleteMultipartUpload` answer is lost, zpq checks the object's multipart MD5 ETag with `HEAD`,
attempts to abort only its own upload ID and checks `HEAD` again after a match; it reports success only if both checks
match and the abort succeeded or the upload was already gone, and otherwise fails with the network/timeout error that
occurred and warns to inspect the object before retrying. On Azure, a lost `Put Block List` reply has no post-check.
Give S3 output buckets a lifecycle rule such as `AbortIncompleteMultipartUpload` with `DaysAfterInitiation: 1`. See
[remote-output.md](remote-output.md) for the full contract.

## Errors

A request that cannot be read answers `{"error":"bad_json","reason":R}`, plus `"field":F` when `R` is `BadFieldType` or
`ConflictingSqlFields`. `ConflictingPlanFields` (`plan` or `partial` beside a field that it excludes, also beside `sql`)
usually comes without `field`.
Malformed JSON (syntax errors, truncation, trailing text, invalid escapes or UTF-8, raw control characters), duplicate
known fields (`DuplicateField`), and fields of the incorrect type (`BadFieldType`, including a non-positive or unparseable
`max_memory`) are rejected before any input is opened. Standard JSON string escapes (`\"`,
`\\`, `\n`, `\uXXXX`) are decoded.
Other error envelopes are `{"error":"bad_request","reason":R}` (for example `AggregateOutputUrlConflict`,
`ProfileUrlConflict`, `NoOperation`), `{"error":"budget","reason":R}` (`OverCeiling`, `WaitTimeout`,
`StreamsHoldMemory`), and
`{"error":"result_too_large","reason":"ResultTooLarge","max_result_bytes":N,"hint":...}`.
A query the engine rejects answers `{"error":"engine","reason":R}`, plus `"message"` with diagnostic text, `"column":C`
when the error is about one column (for example `UnknownColumn`, `AmbiguousColumn`, `DuplicateOutputColumn`, but
`ColumnMustBeGrouped` names its column only in `message`),
`"input":I` with `"cause":E` when about one input file, `"s3"` on remote request failures, and `"local_io"` on local
I/O failures. An empty event answers `{"error":"empty_body"}`.

### Reasons that changed in 0.7.0

We sent each of these requests to 0.6.4 and to 0.7.0. The list isn't complete, so treat a `reason` that you don't know
as a refusal. `error` is `engine` unless it says otherwise.

| Request | 0.6.4 | 0.7.0 |
|---|---|---|
| A struct or a list in a `filter`, or a struct inside a struct anywhere (`st.deep`) | `UnknownColumn` | `NestedColumnSelected` |
| `filter` on the elements of a list (`lst.list.element = 1`) | `NestedFilterNotSupported` | `UnsupportedColumn` |
| `aggregate` over the elements of a list | `NestedAggregateNotSupported` | `UnsupportedColumn` |
| `group_by` the elements of a list | `NestedGroupKeyNotSupported` | `UnsupportedColumn` |
| An aggregate with the name of a `group_by` column | `AmbiguousOutputColumn` | `DuplicateOutputColumn` |
| `plan` with `output_url` | answered, and also wrote the result as Parquet if it was a local path; `BadOutputUrl` for `s3://` | `bad_request`/`AggregateOutputUrlConflict` |
| `inputs` with a pattern that matches no file | `OpenFailed` | `NoFiles` |

These are for `sql`, which 0.6.4 had in libzpq but not in the Lambda:

| Query | 0.6.4 | 0.7.0 |
|---|---|---|
| `SELECT *` from a file with a list or a map | `NestedRowOutputNotSupported` | `UnsupportedColumn` |
| A column that both tables of a join have, without its table | `AmbiguousJoinColumn` | `AmbiguousColumn` |
| Another statement than a SELECT, such as `DELETE` | `UnsupportedStatement` | `UnsupportedQuery` |
| `UNION` of different numbers of columns, or of different types | `UnsupportedStatement` | `SetOperationColumns`, `SetOperationTypes` |
| No `FROM` | `MissingFromClause` | `UnsupportedQuery` |
| `SELECT id, count(*)` without `GROUP BY` | `MixedSelectNotSupported` | `ColumnMustBeGrouped` |
| A column that isn't in the file, in a query with `GROUP BY` | `ColumnMustBeGrouped` | `UnknownColumn` |
| `ORDER BY 3` with fewer columns | `OrderByNotSupported` | `UnknownColumn` |
| `HAVING` that compares a number with a text | `HavingTypeMismatch` | `BadValue` or `TypeMismatch` |
| An operator that doesn't take the type of an aggregate (<code>max(id) &#124;&#124; 1</code>) | `PostAggNotSupported` | `TypeMismatch` |
| `USING` a column that a table doesn't have | `JoinKeyNotFound` | `UnknownColumn` |
| `IN` with a subquery of two columns | `UnsupportedJoin` | `UnsupportedQuery` |
| A subquery as a value that has several rows | `SubqueryNotSupported` | `SubqueryRows` |
| `FROM` a pattern that matches no file | `NoMatches` | `NoFiles` |
