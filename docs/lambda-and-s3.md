# zpq on AWS Lambda, and reading S3

How zpq runs on AWS Lambda, the fan-out coordinator, and how it reaches S3 and Azure Blob Storage.

`zpq-lambda` is a static binary for the `provided.al2023` runtime, built for fast cold starts. On 2026-10-05 in
us-west-2, with every function at 3008 MB, zpq 0.4.0's median Lambda `Init Duration` was 18–22 ms on arm64 and
26–35 ms on x86_64 across eleven scenarios (three forced cold starts each). DuckDB 1.5.6 in a Python 3.12 container
image, same region and memory, measured 448–832 ms, and its cold Init + Duration was 2.4× to 5.6× zpq's (x86_64 against
x86_64) in every scenario. Polars 1.44.2, packaged the same way, measured 478–806 ms. The full tables, inputs and
method are in [`docs/measurements/lambda_cold_start_2026-10-05.md`](measurements/lambda_cold_start_2026-10-05.md).

So the intended pattern is cold, bursty and wide: one invocation per file, partition or compaction unit, fanned out
in parallel when the work arrives, with each sandbox free to be thrown away afterwards. Nothing from an earlier
invocation is needed for a correct answer, and concurrency, not sandbox reuse, is how it scales.

Keeping sandboxes warm is not the intended use: keep-warm pings, provisioned concurrency bought to hide
initialisation, or designs that count on a sandbox's connections and caches surviving between calls pay for idle
capacity to save tens of milliseconds. When Lambda reuses a sandbox on its own, zpq handles it: connections idle for
more than 4 s are closed rather than reused (they do not survive a frozen sandbox), and a reused connection found dead
is retried at once on a new one. See [`docs/lambda_capabilities.md`](lambda_capabilities.md) and the request and
response format in [`docs/lambda_requests.md`](lambda_requests.md).

For one query, a request can name Parquet files on S3 or Azure Blob Storage. Use `sql` for a SELECT or
`inputs` with `output_url` for a structured Parquet write. Keep `profile_url` separate from all inputs
and outputs. See [remote output](remote-output.md) for the write options and how to check a lost reply.

## Fanning one query out: `zpq fanout`

Use `--sql` for a grouped query, an aggregate over the whole input or the first rows of an ORDER BY. The coordinator
splits the driving table into contiguous runs of row groups. Workers apply filters and compute unfinished groups. The
coordinator combines equal keys, then runs the rest of the query, including HAVING, expressions over aggregates, windows
over the grouped result, ORDER BY and LIMIT. A small table used by a subquery below the grouping is read by
each worker.

For an ORDER BY with a LIMIT and no grouping, such as the nearest neighbours of an embedding, each worker sends the
first LIMIT + OFFSET rows of its part, and the coordinator takes the first of all of those. Equal rows come in the same
order as from a single process. Only the columns that the answer shows or sorts by are sent, so `SELECT id,
cosine_distance(v, [...]) AS d ... ORDER BY d LIMIT 10` sends no embedding.

SQL answers are an array in `agg`, including when the array contains just one row.

```sh
zpq fanout --function zpq-worker:7 --sql "
  SELECT l_shipmode, sum(l_quantity) AS units, count(*) AS shipments
  FROM 's3://bucket/lineitem/*.parquet'
  WHERE l_shipdate < DATE '1998-09-01'
  GROUP BY l_shipmode HAVING count(*) > 1000
  ORDER BY units DESC, l_shipmode LIMIT 3"
```

The aggregate flags below use the same protocol, and so does a request with a JSON `join`. If the join's tables are
ordered by its key, each worker can get a range of keys instead of a run of row groups
([aligned and replicated joins](#aligned-and-replicated-joins)).

### Queries that can't be split

`zpq fanout` gives the whole answer or an error, never a part of the answer. With `--sql`, these queries end with
`CannotSplit` and, in most cases, the reason. `zpq query` can run them on one machine.

- **A `DISTINCT` aggregate beside another aggregate,** such as `count(*), count(DISTINCT x)`, with or without a GROUP BY.
  The same goes for a `DISTINCT` aggregate with a `FILTER`. `count(DISTINCT x)` works on its own, beside other `DISTINCT`
  aggregates of the same `x`, and beside `min(x)` or `max(x)` except on a FLOAT or DOUBLE.
- `median`, `quantile` and `string_agg`.
- `UNION`, `INTERSECT` or `EXCEPT` with the split table on one of its sides.
- `GROUPING SETS` where no set has all the keys of the others, such as `((g), (c))`. Others work, and so do `ROLLUP` and
  `CUBE`, but none of them with a `DISTINCT` aggregate.
- A join of the split table with itself.
- A query that reads another table or a subquery after the GROUP BY, for example in HAVING, or after the LIMIT.
- A query that only selects rows, unless it has an ORDER BY with a LIMIT. One without the other can't be split.
  `SELECT DISTINCT` works.
- A window before the GROUP BY or the ORDER BY with a LIMIT.
- A LEFT JOIN whose left side is a subquery with DISTINCT, GROUP BY, ORDER BY or LIMIT.
- A query over CSV files.

Two limits show only while the query runs. If the reply of one worker would be larger than 6 MB, the query ends with
`AnswerTooLarge`. For groups more workers can help. For an ORDER BY only a smaller LIMIT or fewer columns do, since each
worker may have to send LIMIT + OFFSET rows. If the coordinator runs out of memory, it ends with `ExceededMemoryBudget`,
and a larger `--max-memory` helps.

### How the work is divided

Named inputs go straight to workers unless the query needs a join. Optional `--counts` hints affect
balancing only. For SQL joins a worker chooses the largest table that can be split while preserving the
row order of a single process. For a glob or a join,
one worker first expands the names, reads the footers and reports row group counts, column sizes,
file versions and the common schema. The coordinator binds the query against those schemas before
issuing the shares.

Without `--workers` the coordinator chooses how many workers to use. Where a preparation has read the footers (globs,
joins, and files that store a column as two types), it knows the bytes of the columns the query reads: one worker for
each 128 MiB, or up to 32 while each still reads 16 MiB, balanced by those bytes. For other named inputs it has no
sizes, and takes 8 MiB for each row group in `--counts` (or each file, without it) and at least 32 workers, balanced by
row groups. An aligned join gets up to 32 ranges.

`--concurrency` (default 128, maximum 256) guides the choice of worker count and limits simultaneous calls. Extra
shares wait their turn. For example,
`--workers 200` still gives 200 shares, and `--concurrency 10` on a large query still allows the coordinator
to choose 32 workers, ten at a time. Where the account or the function has fewer free
slots than that, Lambda refuses the calls past them (HTTP 429), and each is sent again when one of the query's own calls
ends. With none of them running, a query refused three times in a row fails with Lambda's error.

```sh
zpq fanout --function zpq-worker:7 \
  --input s3://bucket/lineitem.parquet \
  --aggregate "sum(l_quantity) AS qty, avg(l_discount) AS disc, count(*) AS n" \
  --group-by "l_returnflag, l_linestatus" --order-by "l_returnflag, l_linestatus"
```

Repeat `--endpoint http://host:port` to distribute invocations among local Lambda endpoints. A base URL gets the
Lambda Invoke path; a URL with a path uses that path verbatim. Local endpoint requests are unsigned unless
`--sign-endpoints` is given (with dummy environment credentials, to exercise SigV4 against an emulator). AWS Invoke
uses the same HTTP/TLS pool and SigV4 signer as S3; function ARNs and qualifiers are preserved. AWS mode requires
`--region` or `AWS_REGION` / `AWS_DEFAULT_REGION` and execution-role credentials in the environment.

A release has no Lambda function to download. Build it from the release's tag:

```bash
git clone --branch v0.7.1 https://github.com/chicagobuss/zpq && cd zpq
zig build lambda -Doptimize=ReleaseFast -Dstrip=true -Dtarget=aarch64-linux-musl   # zig-out/bin/zpq-lambda
```

Workers refuse a coordinator built from another version or commit (`OtherProgram`), including a later
commit of `main`. With a worker of 0.6.4 it fails with `UnsupportedPartialVersion`. Worker refusals report
`WorkerRefused: <Reason>`.

A coordinator of 0.6 can use the workers of this version. So upgrade the function first, then the program. Replacing all
workers of a function together is the simplest. While some are of 0.6 and some of this version, a coordinator of 0.6
refuses two kinds of query: with `SchemaMismatch`, named files grouped by a TIME or TIMESTAMP, and with `WorkerRefused`,
a pattern whose files store a column as different types, if a worker of this version prepared it.

If you invoke workers yourself, distinguish the two protocols. SQL, aggregate flags and JSON joins use
`prepare_partial` and `partial`. `prepare_aggregate`, `plan` and `partial_aggregate` are those of 0.6
([format](../tools/serverless/PLAN-V1.md)).

If a URL has an Azure SAS in it, the requests to the workers contain the whole key, and so do their answers to
`prepare_partial` and `partial`. Don't log either of them. To keep the key out of both, set `AZURE_STORAGE_SAS_TOKEN`
for the functions and leave it out of the URL. Patterns and joins need that: with the key in the URL, a worker without
other credentials refuses them (`WorkerRefused`, `NoCredentials`).

The coordinator checks the program revision,
query, grouping, share and file versions. It emits an answer only after every share has arrived and
passed those checks. A worker can send up to 6 MiB including the JSON envelope. The coordinator buffers
four reply bodies at a time, and up to 16 while they and the groups fit in half of its limit. Decoding, the merged
groups and the rest of the query share
three quarters of the Lambda function's memory, or 384 MiB for a 512 MiB function. The CLI uses
384 MiB by default. Set `zpq fanout --max-memory SIZE` to change the CLI coordinator's allowance.
`--scan-all` tells the workers to ignore the files' statistics and test every row, as it does for `zpq query`.
The `max_memory` inside `request` applies to each worker.

The summary reports `coordinator_limit_bytes` and the peak charged through the final sort as
`coordinator_peak_bytes`. Packaging the reply follows. If the coordinator returns
`ExceededMemoryBudget`, increase its memory. More workers can help when a worker hits
`AnswerTooLarge` with groups. They cannot reduce the number of distinct keys the coordinator has to keep.

When named files store a column used by the query as different types, the coordinator discards the
first round, prepares the files together and asks once more with a common schema and pinned versions.
The summary reports `rounds: 2`, the `prepare_reason` and the time spent in the first round as `discarded_ms`.
Incompatible types fail as they do in one process. AVG and numeric sums
keep their unfinished state through the merge so an intermediate total can exceed the final type's range.

`worker_stats` lists the shares that produced the answer.
`worker_totals` sums their `rows_in` and `row_groups_in` and reports the largest worker
`total_ms` as `max_total_ms`. Its `pool` sums `get_requests`, `head_requests`, `bytes_fetched`
and `retries`. These numbers exclude preparation and any discarded round. The coordinator
itself sends Invoke requests and makes no S3 calls.

The same `zpq-lambda` binary coordinates events containing `"operation":"fanout"`. For SQL, supply
`{"sql":"SELECT ..."}` as the value of `request`. Here is an example using the aggregate flags.

```json
{"operation":"fanout","function":"zpq-worker:7","request":{"inputs":["s3://bucket/data.parquet"],"aggregate":"count(*) AS n"}}
```

Events also accept `workers`, `endpoints`, `sign_endpoints`, `region`, `counts` (or `row_group_counts`),
`concurrency`, `order_by` and `limit`. The CLI accepts a complete worker request as `--request JSON`. For one table,
`row_groups`, `columns`, `select`, `column_order`, `output_url`, `source_snapshots` and `alignment` in it are refused
(`UnsupportedFanoutQuery`). Other fields that a fan-out has no use for are ignored, `order_by` and `limit` too: those
belong beside `request`.
`zig build test-fanout -Doptimize=ReleaseSafe` exercises real worker processes behind localhost Runtime and Invoke
APIs and compares answers with whole-query execution and DuckDB 2.0.

Each response reports planning, scatter, decoding and merge time, transport connection counts and wait time, and
per-worker issue offsets, Invoke time and request/response bytes. Worker statistics contain execution metadata;
partial rows are consumed by the coordinator and omitted from its response.

### Aligned and replicated joins

Pass a join description in `--request` (or the coordinator event's `request`). By default the coordinator tries
aligned splits: a worker prepares disjoint key ranges from the fact and build footers, then each worker reads and
joins the row groups overlapping its range. Both sides filter to that range, so keys shared at row-group boundaries
belong to one worker and no rows move between workers. The footers' bounds and NULL counts are trusted here as
elsewhere, for `LEFT` and `NOT IN` too; with `scan_all` every worker reads all row groups and tests each key.
This permits ordered fact/fact joins such as PDS-H lineitem/orders on orderkey, with replicated small dimensions
beside the aligned build.

```json
{"inputs":["s3://bucket/facts.parquet"],"aggregate":"count(*) AS n, sum(amount) AS total","group_by":"region","join":{"kind":"inner","fk":"customer_id","build":{"path":"s3://bucket/customers.parquet","key":"id","columns":["region"]}}}
```

Alignment currently takes signed integer keys with complete, non-null footer bounds. Row-group ranges must be
ordered without strict overlaps; an equal key at adjacent boundaries is supported. The planner derives physical
selections from real footers rather than count hints. Degenerate repeated keys can yield fewer workers than requested.
If alignment is unprovable, auto mode falls back to a replicated build. Set `"join_strategy":"aligned"` to require
alignment and receive `AlignedJoinUnordered`, `AlignedJoinMissingStats`, `AlignedJoinKeyType` or `AlignedJoinNoKeys`.
Only a `NOT IN` whose build has a filter or joins of its own reads that build whole under `scan_all`.
Set `"join_strategy":"replicated"` for a known small side, skipping alignment preparation. Then the inputs and the
joined tables may be S3 paths, globs or files that every worker has, and keys may have any type that SQL can join.
The response's `protocol` says `aligned` or `partial`.

Inner and left joins require unique build keys, after the build's own `filter`, and fail with `DuplicateBuildKey`
otherwise. The request's `filter` comes after the join, so it can't make keys unique. An aligned join looks for
repeated keys only between the lowest and the highest key that the inputs' footers have; with `scan_all` no footer is
believed, so a repeated key anywhere in the build is refused. Semi joins test membership. Anti joins use `NOT IN` NULL
semantics and take one key; with `"not_exists":true` a NULL matches nothing, and `fk_more` and `key_more` can name
further keys. Stars and nested dimensions are accepted.

Every name in `join` is a column of one table: `fk` and `fk_more` of the inputs, or of the build that they stand in,
and all others of their own build. The names in `filter`, `aggregate` and `group_by` can be the inputs' or those that a
build publishes in `columns`. One that several tables have is refused (`AmbiguousColumn`); `columns_as` gives a build's
column another name.

The worker fetches only the build columns it needs, and holds them within its memory budget (`max_memory`). A build
that does not fit fails with `JoinBuildExceedsBudget` while it is read.
Of an aligned join each worker holds its own range of the main build, and the tables beside it whole.

Every response says which version of a source it is of, and all of a query's have to be of the same one: a source that
is replaced meanwhile fails with `SourceChanged`. With more than one worker that takes exact versions, such as strong
ETags (`InexactSourceVersion`). Workers also agree on the inputs' schema and the common query. A worker of another
version refuses before input I/O. There is no shuffle or exchange pass.

For S3 and Azure Blob Storage, zpq checks the version of each remote file as it reads. If it detects a
change during the query, it fails with `SourceChanged`. The
version is the store's ETag, strong or weak, quoted or not. For a store that sends none it is the file's length together
with its `Last-Modified`. With a weak ETag or none a change between two reads may go unnoticed, for example if the new
file has the same length and was written within the same second. So such files are never read twice to answer
`ORDER BY ... LIMIT` faster, and later queries read their footers anew. If memory runs out when the first rows are out,
the query makes its answer again from the start and compares what is out with it. If that isn't the same, it fails with
`SourceChanged`. This is apart from the aligned joins above, which need a strong ETag for each source.

For SQL and aggregate fan-out with multiple workers, each remote path read more than once needs a strong ETag.
This includes a file split across workers and a small table read by every worker. If the store supplies only a weak
ETag or none, multi-worker fan-out fails with `InexactSourceVersion` (use `--workers 1` or give each worker separate files). A different version of the same path within a
round fails with `SourceChanged`. If column types require a second round, it starts a fresh snapshot and discards
all first-round results.

S3 access: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` / `AWS_REGION` (on Lambda, the execution
role's). `S3_`-prefixed variables of the same names, plus `S3_ENDPOINT_URL`, target S3-compatible stores such as R2 or
RustFS. If `S3_ACCESS_KEY_ID` is set, key, secret and session token come from the `S3_` variables only, and `S3_REGION`
goes before `AWS_REGION`. If it isn't, they come from the `AWS_` variables, and `AWS_REGION` goes before `S3_REGION`.
Google Cloud Storage works through its S3-compatible interface: use `s3://` URLs with
`S3_ENDPOINT_URL=https://storage.googleapis.com`, `S3_REGION=auto` and an HMAC key in `S3_ACCESS_KEY_ID` and
`S3_SECRET_ACCESS_KEY`. `S3_NO_SIGN_REQUEST=1` sends requests unsigned, for buckets that allow public reads; like
signed requests, these need `S3_REGION` or `AWS_REGION` (here `S3_REGION` goes first), and zpq reports a missing region
as such. The endpoint's host is
a name or an IPv4 address in the usual form (`10.0.0.1`). IPv6 addresses aren't supported.

Azure Blob Storage access: `AZURE_STORAGE_ACCESS_TOKEN` / `AZURE_ACCESS_TOKEN`, service principal (`AZURE_TENANT_ID`,
`AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, optional `AZURE_AUTHORITY_HOST`), Managed Identity (`IDENTITY_ENDPOINT`,
`IDENTITY_HEADER`, or `AZURE_IMDS_ENDPOINT`), SAS (`?sv=...` inline, `AZURE_STORAGE_SAS_TOKEN`, or connection string),
SharedKey (`AZURE_STORAGE_KEY`, `AZURE_STORAGE_ACCOUNT_KEY`, or `AZURE_STORAGE_CONNECTION_STRING`), or anonymous
(`AZURE_STORAGE_ANONYMOUS` / `AZURE_NO_SIGN_REQUEST`). Override endpoints with `AZURE_STORAGE_ENDPOINT` and
`AZURE_STORAGE_ACCOUNT` (or `AZURE_STORAGE_ACCOUNT_NAME`).

Other remote and Lambda settings: `ZPQ_S3_PRECONNECT` (warm connections opened on init, default 4, max 8),
`ZPQ_S3_IN_FLIGHT`, `ZPQ_S3_FOOTER_PROBE`, `ZPQ_S3_WINDOW_KIB` (see [execution_knobs.md](execution_knobs.md)),
`ZPQ_MAX_EXPRESSION_DEPTH` (expression depth limit for the service and Lambda), and `ZPQ_AZURE_*` timeout overrides.
Lambda keeps a 1 s watchdog margin before the invocation deadline (`DeadlineExceeded`).

Every S3 connection has deadlines, in milliseconds, each overridable from the environment:

| wait | default | variable |
|---|---:|---|
| TCP connect (per address) | 5 000 | `ZPQ_S3_CONNECT_TIMEOUT_MS` |
| TLS handshake | 5 000 | `ZPQ_S3_HANDSHAKE_TIMEOUT_MS` |
| first byte of a response, after the request is sent | 10 000 | `ZPQ_S3_FIRST_BYTE_TIMEOUT_MS` |
| no byte received or sent mid-transfer | 10 000 | `ZPQ_S3_IDLE_TIMEOUT_MS` |
| a request and its response in all, at least | 30 000 | `ZPQ_S3_REQUEST_TIMEOUT_MS` |
| the slowest transfer let run, in KiB/s (0: none is bounded by size) | 64 | `ZPQ_S3_MIN_RATE_KIBS` |
| CompleteMultipartUpload in all | 900 000 | `ZPQ_S3_COMPLETE_TIMEOUT_MS` |

Azure Blob Storage has the same ones. For its connections alone, each can be set with `ZPQ_AZURE_` in place of
`ZPQ_S3_`.

The idle timeout restarts at every byte. The whole-request bound is the longer of 30 s and the time
to transfer the bytes at the minimum rate. A server trickling a byte at a time cannot outlast it.
PUT uploads (`UploadPart` / `Put Block` and single `PutObject` / `Put Blob`) also check a 10-second sliding send-rate
window against `ZPQ_S3_MIN_RATE_KIBS` and retry on a fresh connection (avoiding the stalled peer address when multiple
addresses are available) if outgoing throughput drops below that floor.
On a link slower than 64 KiB/s, lower the rate. CompleteMultipartUpload has its own bound instead: S3 can take
minutes over a large object, sending whitespace meanwhile, which keeps the idle timeout from firing. A request that
times out is sent again on a new connection when that is safe (GETs, HEADs, object and part PUTs). The retries are
charged to its usual retry budget, so a server that keeps stalling fails the query with the timeout instead of
hanging it. Creating and completing a multipart upload are never sent twice; one that could not connect (DNS, TCP
or the TLS handshake failed, so nothing was sent) is tried again on a new connection within the same budget. When
one of them fails, the error names the request, whether it failed while connecting or after it was sent, and the HTTP
status and S3 error code it was answered with: on stderr from the CLI, and in the Lambda's error JSON as `"s3"`.

An upload that fails part-way is aborted, but an abort can fail too, and a Create whose answer was lost may have
started an upload zpq never hears of. Give the output bucket a lifecycle rule with `AbortIncompleteMultipartUpload`
(a day or so after initiation) so such uploads, and the storage their parts hold, are cleaned up whatever happened.
On Azure Blob Storage, a write that fails after it started leaves uncommitted blocks behind (Blob Storage has no call
to abort them); they never become visible as a blob and Azure discards them after 7 days. See
[remote-output.md](remote-output.md) for permissions, limits, and recovery rules.

# Lambda capabilities

Findings driving the architecture are in [`docs/lambda_capabilities.md`](lambda_capabilities.md).
