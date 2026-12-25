# Profiling a query

`zpq query` can record where a query spends its time: a per-thread trace you open in Perfetto, and a summary that
fits in a terminal. The Lambda returns the same summary in its response. Use them to find out which phase,
column or request to work on next. A flamegraph shows which functions are hot; the profile shows which phase, row group
and column chunk each thread was in at a given time, and how the threads overlapped. For a flamegraph, use
`just flamegraph <zpq args>`. `zpq` and `zpq-lambda` keep their frame pointers, so `perf record --call-graph=fp` works too.

```bash
zpq query data.parquet --aggregate 'sum(x) AS s' --profile trace.json      # trace for ui.perfetto.dev
zpq query data.parquet --aggregate 'sum(x) AS s' --profile-summary         # summary on stderr
zpq query data.parquet --aggregate 'sum(x) AS s' --profile-summary=json    # the same, as one JSON line
```

Both flags work with every SELECT and flag query shape (aggregate, GROUP BY, `--output` writes, `--format` printing, `--query`) and
with local, S3 and Azure Blob inputs (`UPDATE` refuses `--profile` and `--profile-summary`). The query's normal output is unchanged: stdout still carries the answer, and the profile
summary goes to stderr (with `--summary=json`, use `--profile-summary=json`, which writes a `profile` JSON line before
the `summary` line).

## Spine engine (0.7.0)

When running on `src/spine/` (`meta.engine == "spine"`), `--profile` and `--profile-summary` record the spans and
counts that the new engine measures directly, reusing the same monotonic clock sites as `--summary=json`:

- **Recorded:** `query`, `parse_query`, `plan`, `scan`, `scan_worker` (per-thread CPU and page faults), `decode`,
  `filter`, `aggregate`, `merge`, `finalize`, `phase_wait`, `encode`, `copy_rg`, `sink_write`, `footer_write`,
  process CPU/RSS, `cpu.ledger_peak` (maximum across every attempt, including failed ones before a retry),
  `cpu.ledger_limit` (when bounded), and answering-attempt logical row-group pruning totals (`prune.row_groups`,
  `prune.skipped`, `prune.full_match`, `prune.dict_pruned`), and for files in S3 and Azure Blob every
  request but listings (`http_get`), remote writes (`upload_create`, `upload_wait`, `upload_complete`, `http_put`), how
  the ranges wanted from row groups that are fetched whole were planned as
  requests (`plan_ranges`), and the requests in flight. A HEAD counts as a GET. A query that ends early, as with a
  LIMIT, sends fewer than were planned, and row groups that are read page by page aren't part of that plan.
- **Omitted (absent from text and JSON, never reported as `0`):** per-page `decompress`, per-`column_chunk` /
  `chunks` / `chunk_ns` / `top_chunks`, the breakdown of opening and reading files (`open_inputs`, `open_file`,
  `footer_batch`, `footer_fetch`, `footer_parse`, `fetch`, `local_read`, `local_backend`, `io_choice`), and with it
  the local fields of `io`, `zstd_plan`, `prune.filtered` / `prune.pages` / `prune.pages_skipped` /
  `prune.stats_answered` / `prune.skipped_by`, `engine.read_ns`, `peak_buffered_bytes`, and unset
  `s3_preconnect_ns` / `s3_preconnect_opened`. Without a request to a store there is no `io` at all.

## The trace

`--profile PATH` writes a [Chrome Trace Event](https://docs.google.com/document/d/1CvAClvFfyA5R-PhYUmn5OOQtYMH4h6I0nSsKchNAySU)
JSON file. Open it at <https://ui.perfetto.dev> (Open trace file) or load it with Perfetto's trace processor
(`pip install perfetto`). Every thread that did work has its own track (`main 0`, `writer 0`, `sampler 0`, `parse N`
on the 0.7.0 spine engine; `main`, `scan N`, `fetch N`, `encode N`, `writer`, `upload N`, `sampler` on the 0.6 engine
path), and the spans on a track nest.

| Span | Phase | What it covers | Arguments |
|------|-------|----------------|-----------|
| `query` | other | The whole `runQuery`, on the calling thread. | |
| `open_inputs` | open | Opening every input: mmap for local files; footer fetches, range planning and range fetches for S3. Same timestamps as `wall_ms.open` in `--summary=json`. | `files` |
| `open_file` | open | One local file's open, stat and mmap. | `file`, `bytes` |
| `footer_batch` | wait | The coordinator waiting for parallel footer work. | `files` |
| `footer_fetch` | footer | One S3 object's footer fetch (one suffix, plus a remainder when the footer does not fit), on a fetch thread. | `file`, `cache` (0 cold, 1 cached and unchanged, 2 cached but stale) |
| `footer_parse` | footer | Thrift-decoding one footer. | `file`, `bytes` |
| `parse_query` | plan | Parsing the filter, aggregates and keys against the schema. Same timestamps as `wall_ms.parse`. | |
| `plan` | plan | Building the scan's work list and sizing its workers. | 0.6: `work_items`, `workers`, `row_groups`; 0.7.0 spine omits extra args |
| `phase_wait` | wait | Waiting for a preceding pipeline phase to complete (0.7.0 spine). | |
| `plan_ranges` | plan | The S3 range plan: row-group pruning, coalescing, compact-buffer layout. | `ranges` (chunk ranges wanted), `merged` (after coalescing), `fetch_jobs` (requests, after splitting big ranges), `bytes`, `row_groups`, `row_groups_pruned` |
| `fetch` | wait | The coordinator waiting for the range fetches. | `jobs`, `bytes` |
| `http_get`, `http_put` | io | One request to S3 or Azure Blob, every retry included. | GET: `range_start`, `range_end` (exclusive), `bytes`, `flags` (HTTP status), `attempts`, `reused` (pooled connection), `ttfb_ns` (send to first response byte), `acquire_ns` (pool wait plus connect and TLS), `body_ns` (first byte to last); PUT: `part` in place of the range |
| `scan` | wait | The coordinator waiting for the scan workers. Same timestamps as `wall_ms.scan`. | `workers` |
| `scan_worker` | other | One worker's life. | `worker`, `items`, `user_ns`, `sys_ns`, `minor_faults`, `major_faults` (this thread's CPU and page faults, from `getrusage(RUSAGE_THREAD)`) |
| `worker_release` | other | A worker freeing its decode arena and scratch after its last row group. | `worker` |
| `row_group` | other | One row group (or, when aggregates are split across workers, one share of one). | `file`, `rg`, `decision` (`skip`, `full_match` or `filter`), `rows`, `reason` (the filter column whose statistics skipped it), `columns` (chunks decoded) |
| `prune_pages` | prune | Loading page indexes and pruning pages with the filter. | `pages`, `pages_skipped` (of the decoded chunks) |
| `decode` | decode | Decoding a row group's columns. Same timestamps as `worker_ms.decode`. | 0.6: `file`, `rg`, `columns`; 0.7.0 spine omits per-file/column args |
| `column_chunk` | decode | One column chunk, page pruning, decompression and decoding included. | `file`, `rg`, `col`, `column`, `types` (codec/encoding/physical type), `bytes_in` (compressed), `bytes_out` (uncompressed) |
| `decompress` | decompress | One page's decompression, inside its `column_chunk`. | `types` (codec/page type/page encoding), `bytes_in`, `bytes_out` |
| `filter` | filter | Evaluating the filter over a decoded row group. With `stats_fold`, the timestamps of `worker_ms.filter`. | 0.6: `rows`, `selected`; 0.7.0 spine omits extra args |
| `stats_fold` | aggregate | Answering aggregates from statistics. | `answered` |
| `aggregate` | aggregate | Folding selected rows into the accumulators or group table. The timestamps of `worker_ms.fold`. | 0.6: `rows`, `calls`; 0.7.0 spine omits extra args |
| `merge`, `finalize` | merge | Merging per-worker results; building the answer. | |
| `reencode` | wait | The write path's dispatcher waiting on its window of row groups. | `row_groups`, `workers`, `window` |
| `encode_rg` | other | One output row group on an encode thread. | `file`, `rg`, `passthrough` (byte copy) |
| `project` | project | Applying the selection and copying values into the output buffers. | `rows`, `columns` |
| `encode`, `encode_chunk` | encode | Synchronous encoding (and compressing), and each column chunk. | 0.6: `col`, `codec`, `bytes_in`, `bytes_out`, `values`; 0.7.0 spine records `encode` without chunk args |
| `encode_work` | encode | An executor worker's active turn encoding a row group. | |
| `encode_job` | wait | An instant at job completion carrying its elapsed time, including waits; this and synchronous `encode` reconcile with `worker_ms.encode`. | `elapsed_ns`, `columns`, `rows` |
| `copy_rg` | write | A byte-copied row group. | `bytes` |
| `sink_write` | write | Bytes handed to the output (file, multipart upload, row-group buffer, or stdout for `--format`). | `bytes` |
| `upload_create`, `upload_complete` | io | Starting and completing a multipart upload (a single PUT when the output fits one part). | `parts` |
| `upload_wait` | wait | Waiting for the last parts to finish uploading. | `parts` |
| `footer_write` | write | Writing the output footer. | `bytes` |
| `zstd_plan` | wait | A zstd write's compression priority and the pages each form took (an instant). | `priority` (0 size, 1 speed), `raw_pages`, `literals_pages`, `level1_pages`, `level3_pages`, `rechecked` (pages whose cheaper form failed its full-page checks) |

Counter tracks: `requests in_flight` and `bytes in_flight` (S3 requests and the bytes they move, stepped exactly where
they change), `buffered bytes` (encoded row groups waiting for the writer), and `rss bytes` (resident memory, sampled
every 2 ms by the `sampler` thread, and at the start and end). The sampler keeps 4096 samples in a buffer of its own,
outside the event cap; when it fills, every other sample is dropped and the period doubles, so a long query's series
still covers the whole run.

The trace ends with a `zpq` member: `event_cap`, `dropped_events` (lost to the cap during the query) and
`omitted_events` (left out to keep the Lambda's trace under its size cap; see [What it costs](#what-it-costs)).

The trace's `otherData` holds the run's metadata: zpq version, build mode, target triple, CPU count, the parallelism
and memory budget the engine sized itself from, whether it ran on Lambda (and the memory tier), the start time, and
the query as typed.

Two gaps: page-level `decompress` spans are recorded on the aggregate scan, where each worker owns a decode scratch;
the write and `--format` paths record whole column chunks, decompression included. Decoding a FIXED_LEN_BYTE_ARRAY
DECIMAL or an INT96 column records no page spans either.

## The summary

`--profile-summary` condenses the trace. Each section answers one question.

```
zpq profile: 13.21 ms wall, 18 threads, 590 events
  cpu user 80.2 ms, sys 31.8 ms (8.5 cores); 14100 minor faults
  rss peak 97 MB (this run), 3 MB at start
  0.4.0 fast x86_64-linux-gnu, 16 cpus, parallelism 16
```

A Lambda run that started S3 connections during init adds `s3 preconnect: N connection(s) in X.XX ms`: how many had parked by the time the profile was taken, and how long init spent starting them. The handshakes run after init returns. The same two numbers are `s3_preconnect_ns` and `s3_preconnect_opened` in the JSON metadata.

Wall time is the `query` span. `cores` is process CPU over wall: how much of the machine the query used.

`rss peak` is this run's peak resident memory, not the process's: a warm Lambda would otherwise report an earlier
invocation's peak. On Linux the kernel's high-water mark is reset when profiling starts (`/proc/self/clear_refs`) and
read when it ends (`this run`). Where that reset is refused, the highest RSS sample stands in (`sampled`, a lower bound
that can miss a spike shorter than the sampling period); where there is neither, the process's lifetime peak (`process
lifetime`). A warm process still holds memory from earlier runs, and the peak includes it; `at start` (JSON `start_rss`)
is the resident memory when the run began, so the difference is what this run added.

An aggregate or a write adds `memory ledger peak X MB of Y MB (--max-memory)` (JSON `ledger_peak`, `ledger_limit`):
the most its memory ledger held at once, by its own count. Against `rss peak` it shows how close that count is to what
was resident: well above it, the query refuses or narrows before it needs to; below it, by about the documented fixed
slack (see `--help`), as expected.

```
phase          wall ms   busy ms  share ms  alone ms    spans
  decompress      ...
```

- **wall**: time at least one thread was in the phase.
- **busy**: the phase's exclusive time (a span's duration minus its children's) summed over threads. This is time on
  the thread, not CPU time: it includes page-fault stalls and any time the thread was descheduled, and for `io` it is
  time blocked on the network. Compare it with the `cpu` and `scan` lines (from `getrusage`) for CPU.
- **share**: the phase's share of the wall time. Every instant of the query's wall time is split across the phases
  running then, in proportion to how many threads ran each, so the column sums to the wall time (with `(idle)`, when no
  thread was doing tracked work) and says where the wall time went when phases overlap. It is not a critical path: it
  does not follow dependencies between threads. A phase whose `share` is small next to its `busy` ran in parallel
  with others and made little difference to the wall time.
- **alone**: wall time the phase ran with no other phase running: the serial part, which more threads cannot hide.

Waiting (a coordinator joining its workers, the dispatcher waiting on its window) is neither busy nor given a share of
the wall time. Exclusive time of the container spans (`query`, `scan_worker`, `row_group`, `encode_rg`) is `other`:
per-row-group bookkeeping, thread start-up and the like.

```
top column chunks by time (48 chunks, 70.45 ms in all)
       ms  decomp   in MB  out MB    MB/s  codec/encoding     rg  column
```

The ten costliest column chunks, decode and decompression together; `decomp` is the share spent decompressing, `MB/s`
the uncompressed bytes over the chunk's time.

```
io     local mmap: 1 file(s), 166.7 MB mapped
io     12 GET + 0 PUT, 45.1 MB; avg acquire 1.2 ms, ttfb 23.1 ms, body 40.2 ms
       9 reused / 3 new connections, 0 retries, 0 errors, peak 8 in flight
       coalescing: 48 chunk ranges -> 12 merged (4.0x) -> 12 requests
prune  row groups: 2 total, 0 skipped, 0 full match
scan   2 workers: user 0.0 ms, sys 0.5 ms, 34 minor faults
engine parse 0.56 decode 0.50 (wall 0.55) eval 0.00 ms
       agg 0.04 encode 0.00 ms
```

On the 0.6 engine path, `engine` also prints `read` and a trailing parenthetical, and `prune` prints page-pruning
and `skipped by statistics of` lines. Also on the 0.6 engine path only, the first data wave of a query keeps at most 8
data-range requests in flight until the first data-range response header arrives, then at most 16 (`ZPQ_S3_FIRST_WAVE`
sets that first cap, default 8; 16 starts at the full cap). On the 0.7.0 spine engine, `ZPQ_S3_FIRST_WAVE` has no
effect; concurrent reads cap at `ZPQ_S3_IN_FLIGHT` (default 64 outside Lambda, 8 on arm64 Lambda, 16 on x86_64 Lambda).
`peak` above is whatever was in flight.

A zstd write adds the priority its pages were compressed with and, under `speed`, the form each took and how many
failed their page checks (see `--compress-priority` in [capabilities.md](capabilities.md)):

```
zstd   priority size: level 3 for all 117 pages
zstd   priority speed (lambda 100): 0 pages raw, 35 literals only, 64 level 1, 18 level 3; 7 failed their page checks
```

The `prune` lines cover scans: the write path records no row-group decisions, so a write's summary leaves them out (its
JSON `prune` counts are zero).

`engine` prints the sums behind `--summary=json`'s `wall_ms` and `worker_ms` fields in **milliseconds** in text output
and **nanoseconds** in `--profile-summary=json`. They are taken from the very timestamps the engine uses, so they match;
`decode` is time summed over workers and `wall` the scan's elapsed time.

`--profile-summary=json` prints the same as one JSON object (`total_ns`, `idle_ns`, `threads`, `events`, `dropped`,
`event_cap`, `cpu`, `meta`, `phases`, `prune`, `engine`, plus `io` when remote requests ran, `workers` when scan
workers ran, `cpu.ledger_peak`/`cpu.ledger_limit` when bounded, `zstd` on zstd writes only, and `top_chunks` on the
0.6 engine path only; all times in nanoseconds), for scripts that compare runs.

## On Lambda

Add `"profile": true` to the request: the response gains a `"profile"` member with the JSON summary, a few KB however
large the query (column names are cut to 128 bytes, the query to 512). Add `"profile_url": "s3://bucket/key.json"` to
also upload the full trace there (it implies `profile`); the response then carries
`"profile_trace": {"url": ..., "bytes": N}`, or `{"url": ..., "error": ...}` if the upload failed, which does not fail
the query. The trace replaces what is at that address, so an input or `output_url` there is refused
(`ProfileUrlConflict`). An answer that would get too long with its summary has `"profile_omitted": true` instead. See [lambda_requests.md](lambda_requests.md).

## What a profile contains

Treat a trace like the query that made it. On the 0.7.0 spine engine, spans do not attach file paths or column names;
the trace records the command line as typed (CLI) or the request body (Lambda, up to 4 KB, with inline SAS tokens
redacted), the zpq version, and the machine's CPU count and memory (the 0.6 engine path also attaches every input path
and column name to spans). It reads no credentials and no row values, but anything written into a path or the query is
recorded as given. The Lambda's `profile` summary carries the request cut to 512 bytes. Share or upload traces only
where the paths, names and query may be seen, and point `profile_url` at a bucket with the same access controls as the
data.

## What it costs

Profiling is compiled in by default and switched on per query. Off, a span site costs one branch on a null pointer;
`-Dprofile=false` compiles the sites out. On, a span is two monotonic clock reads (`src/clock.zig`) and a store into the
recording thread's own buffer: no locks or atomics on the hot path. The in-flight counters take one atomic add per S3
request.

Memory. The event buffers take at most 1/32 of the query's memory budget (`--max-memory`, else the Lambda tier or the
cgroup or machine memory), never more than 2^20 events (about 72 MB), and that share is taken out of the budget the
engine plans with, so a query that fits its budget still fits with profiling on. Past the cap, events are counted as
dropped: the summary says so (`dropped` and `event_cap` in JSON), and so does the trace. The CLI streams the trace to
its file. The Lambda builds it in memory before uploading it, after the query has released its own memory, and stops
at 1/16 of the budget (between 1 and 256 MiB); the events left out are counted. Nothing in profiling fails the query:
a summary or upload that cannot be made is reported in the response instead.

Measured 2026-10-06 on a 16-core Ryzen AI Max+ 395 (`taskset -c 0-15`, page cache warm, a shared and busy machine, so
best-of-runs is the statistic), ReleaseFast, against the same tree without profiling:

| | engine `total_ms`, all 14 scenarios | process wall, direct exec (5 small queries) |
|---|---|---|
| Compiled in, off | within 1 ms resolution of the baseline everywhere (best-of ratios 0.90–1.05) | 0.98–1.01× |
| On (`--profile FILE --profile-summary`) | within 1 ms of off (ratios 0.90–1.05) | +0.5–2.4 ms (1.03–1.12×) |

Switched on, a query pays a fixed few hundred microseconds (starting the sampler thread, reading the machine's
limits) plus writing the trace and summary after the query, which is what moves the short queries most; the spans
themselves (about 600–900 per query here) cost too little to show. The Lambda binary grows 2.8% (4.80 to 4.93 MB
stripped, 2.16 to 2.22 MB zipped); a local exec-to-first-poll and exec-to-first-answer test showed no difference
(0.23 ms and 0.54 ms median, both builds, profiling off).

## Reading a trace programmatically

Perfetto's trace processor answers questions the summary does not. Exclusive time per span name:

```python
from perfetto.trace_processor import TraceProcessor
tp = TraceProcessor(trace="trace.json")
for r in tp.query("""
    select s.name, count(*) n, sum(s.dur) / 1e6 incl_ms,
           sum(s.dur - coalesce((select sum(c.dur) from slice c where c.parent_id = s.id), 0)) / 1e6 self_ms
    from slice s group by s.name order by self_ms desc"""):
    print(r.name, r.n, r.incl_ms, r.self_ms)
```

Each worker's timeline, to see thread start-up and stragglers:

```sql
select t.name, s.name, s.ts, s.dur from slice s
  join thread_track tt on s.track_id = tt.id join thread t using (utid)
where s.depth <= 1 order by t.name, s.ts
```

## Walkthrough

A small aggregate query on `packaging/fixtures/tiny.parquet`:

```bash
zpq query packaging/fixtures/tiny.parquet \
  --aggregate 'count(*) AS n, sum(value) AS s' \
  --profile trace.json --profile-summary
```

```
zpq profile: 2.49 ms wall, 2 threads, 34 events
  cpu user 0.0 ms, sys 2.0 ms (0.8 cores); 203 minor faults
  rss peak 8 MB (this run), 3 MB at start
  memory ledger peak 0 MB of 4819 MB (--max-memory)
  0.6.3 fast x86_64-linux-musl, 20 cpus, parallelism 20

phase          wall ms   busy ms  share ms  alone ms    spans
  plan            0.63      0.63      0.63      0.63        2
  decode          0.50      0.50      0.50      0.50       11
  filter          0.00      0.00      0.00      0.00        2
  aggregate       0.03      0.03      0.03      0.03        4
  write           0.00      0.00      0.00      0.00        1
  merge           0.01      0.01      0.01      0.01        6
  other           1.30      1.30      1.30      1.30        3
  (idle)          0.00                0.00

prune  row groups: 2 total, 0 skipped, 0 full match
scan   2 workers: user 0.0 ms, sys 0.5 ms, 34 minor faults
engine parse 0.56 decode 0.50 (wall 0.55) eval 0.00 ms
       agg 0.04 encode 0.00 ms
```

Reading it top down:

- `tiny.parquet` has 2 row groups, so the scan ran 2 workers (even with 20 CPUs available).
- `other` holds 1.30 ms of the 2.49 ms wall time (thread setup and teardown dominate a tiny 3-row file), followed by
  `plan` (0.63 ms) and `decode` (0.50 ms).
- `engine` repeats the same `parse`, `decode` (summed and wall), `eval`, `agg`, and `encode` numbers in milliseconds
  (matching `--profile-summary=json`'s nanosecond fields).

On larger queries, open `trace.json` in Perfetto to see per-worker timelines, thread start-up gaps, and how phases
overlap across workers.
