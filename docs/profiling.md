# Profiling a query

`zpq query` can record where a query spends its time: a per-thread trace you open in Perfetto, and a summary that
fits in a terminal. The Lambda returns the same summary in its response. Use them to find out which phase or
request to work on next. A flamegraph shows which functions are hot; the profile shows which phase each thread was in
at a given time, and how the threads overlapped. For a flamegraph, use `just flamegraph <zpq args>`. `zpq` and
`zpq-lambda` keep their frame pointers, so `perf record --call-graph=fp` works too.

```bash
zpq query data.parquet --aggregate 'sum(x) AS s' --profile trace.json      # trace for ui.perfetto.dev
zpq query data.parquet --aggregate 'sum(x) AS s' --profile-summary         # summary on stderr
zpq query data.parquet --aggregate 'sum(x) AS s' --profile-summary=json    # the same, as one JSON line
```

Both flags work with every SELECT and flag query shape (aggregate, GROUP BY, `--output` writes, `--format` printing, `--query`) and
with local, S3 and Azure Blob inputs (`UPDATE` refuses `--profile` and `--profile-summary`). The query's normal output is unchanged: stdout still carries the answer, and the profile
summary goes to stderr (with `--summary=json`, use `--profile-summary=json`, which writes a `profile` JSON line before
the `summary` line).

## The trace

`--profile PATH` writes a [Chrome Trace Event](https://docs.google.com/document/d/1CvAClvFfyA5R-PhYUmn5OOQtYMH4h6I0nSsKchNAySU)
JSON file. Open it at <https://ui.perfetto.dev> (Open trace file) or load it with Perfetto's trace processor
(`pip install perfetto`). Every thread that did work has a track, named after what it did first (`main 0`, `scan N`,
`fetch N`, `upload N`, `sampler 0`), and the spans on a track nest.

| Span | Phase | What it covers | Arguments |
|------|-------|----------------|-----------|
| `query` | other | The whole query, on the calling thread. | |
| `parse_query` | plan | Parsing the SQL or the flags, opening the inputs, reading their footers, and finding out what each name and type means. Same timestamps as `wall_ms.parse` in `--summary=json`. | |
| `plan` | plan | Choosing how to answer: the attempts, their workers and what each may hold. | `attempts`, `workers`, and `row_groups` if their number is known by then |
| `scan` | wait | The query's thread waiting for one phase's workers. | `workers` |
| `phase_wait` | wait | The workers of a phase that has more than one, waiting for the last of them. | `workers` |
| `scan_worker` | other | One worker's share of a phase. | `worker`, `items`, `user_ns`, `sys_ns`, `minor_faults`, `major_faults` (this thread's CPU and page faults, from `getrusage(RUSAGE_THREAD)`) |
| `plan_ranges` | plan | Planning the requests for row groups that are fetched whole from S3 or Azure Blob. | `ranges` (chunk ranges wanted), `merged` (after joining neighbours), `fetch_jobs` (requests, after splitting big ranges), `bytes`, `row_groups`, `row_groups_pruned` |
| `http_get`, `http_put` | io | One request to S3 or Azure Blob, every retry included. A HEAD counts as a GET. Listings aren't recorded. | GET: `range_start`, `range_end` (exclusive), `bytes`, `flags` (HTTP status), `attempts`, `reused` (pooled connection), `ttfb_ns` (send to first response byte), `acquire_ns` (pool wait plus connect and TLS), `body_ns` (first byte to last); PUT: `part` in place of the range |
| `decode` | decode | Reading and decoding values. Same timestamps as `worker_ms.decode`. | |
| `filter` | filter | Testing the filter on decoded rows. Same timestamps as `worker_ms.filter`. | |
| `aggregate` | aggregate | Folding rows into aggregates or groups. Same timestamps as `worker_ms.fold`. | |
| `merge`, `finalize` | merge | Bringing the workers' results together; finishing the answer. | |
| `encode` | encode | Encoding and compressing columns of a Parquet file. | `columns`, and `rows` if they are a row group's |
| `copy_rg` | write | Pages or a row group copied as they are from a Parquet source. | `bytes` |
| `sink_write` | write | Bytes handed to the output: a file, an upload, or stdout. | `bytes` |
| `upload_create`, `upload_complete` | io | Starting and completing a multipart upload (a single PUT when the output fits one part). | `parts` |
| `upload_wait` | wait | Waiting for the last parts to finish uploading. | `parts` |
| `footer_write` | write | Writing the output's footer. | `bytes` |

A query that ends early, as with a LIMIT, sends fewer requests than `plan_ranges` planned. Row groups that are read page
by page aren't part of that plan.

Counter tracks: `requests in_flight` and `bytes in_flight` (requests to S3 or Azure Blob and the bytes they move,
stepped exactly where they change), and `rss bytes` (resident memory, sampled every 2 ms by the `sampler` thread, and at
the start and end). The sampler keeps 4096 samples in a buffer of its own,
outside the event cap; when it fills, every other sample is dropped and the period doubles, so a long query's series
still covers the whole run.

The trace ends with a `zpq` member: `event_cap`, `dropped_events` (lost to the cap during the query) and
`omitted_events` (left out to keep the Lambda's trace under its size cap; see [What it costs](#what-it-costs)).

The trace's `otherData` holds the run's metadata: zpq version, build mode, target triple, CPU count, the parallelism
and memory budget the engine sized itself from, whether it ran on Lambda (and the memory tier), the start time, and
the query as typed.

Not recorded: single columns and pages, opening a local file, and reading it. A file that is mapped is read while its
values are decoded, so that time is part of `decode`.

## The summary

`--profile-summary` condenses the trace. Each section answers one question.

```
zpq profile: 3.34 ms wall, 14 threads, 461 events
  cpu user 3.0 ms, sys 3.8 ms (2.1 cores); 1513 minor faults
  rss peak 16 MB (this run), 4 MB at start
  0.7.2 fast x86_64-linux-gnu
  machine  20 CPUs on 20 cores
  workers  20 (used 12), one per core (above 16 CPUs); -j N changes it
  memory   peak 5 MB/13.8 GB, 80% of free; --max-memory SIZE changes it
```

If a query ran with fewer workers than it was allowed, `workers` adds `(used N)`. If it read from S3 or Azure, a
`remote` line shows how many requests may run at once and `ZPQ_S3_IN_FLIGHT`. Change hints are omitted when you set the
value yourself. `zpq info` prints the same `machine`, `workers`, `memory`, and `remote` lines without running a query.

In `--profile-summary=json`, `meta` keeps `cpu_count` and `parallelism` and adds `physical_cores`,
`parallelism_reason`, `memory_reason`, and (when present) `cpu_quota` and `cgroup_memory_bytes`; `workers` adds `used`.

A Lambda run that started S3 connections during init adds `s3 preconnect: N connection(s) in X.XX ms`: how many had parked by the time the profile was taken, and how long init spent starting them. The handshakes run after init returns. The same two numbers are `s3_preconnect_ns` and `s3_preconnect_opened` in the JSON metadata.

Wall time is the `query` span. `cores` is process CPU over wall: how much of the machine the query used.

`rss peak` is this run's peak resident memory, not the process's: a warm Lambda would otherwise report an earlier
invocation's peak. On Linux the kernel's high-water mark is reset when profiling starts (`/proc/self/clear_refs`) and
read when it ends (`this run`). Where that reset is refused, the highest RSS sample stands in (`sampled`, a lower bound
that can miss a spike shorter than the sampling period); where there is neither, the process's lifetime peak (`process
lifetime`). A warm process still holds memory from earlier runs, and the peak includes it; `at start` (JSON `start_rss`)
is the resident memory when the run began, so the difference is what this run added.

`memory   peak X/Y, ...` (JSON `ledger_peak`, `ledger_limit`) is the most that the query's memory ledger held at once,
by its own count, and its limit. Against `rss peak` it shows how close that count is to what was resident. Well above
it, the query refuses or narrows before it needs to. Some way below it is expected: the binary, thread stacks, mapped
input and what the allocator keeps back aren't in the ledger (see `--max-memory` in [capabilities.md](capabilities.md)).

```
phase          wall ms   busy ms  share ms  alone ms    spans
  decode          ...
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

Waiting (`scan`, `phase_wait`, `upload_wait`) is neither busy nor given a share of the wall time. What `query` and
`scan_worker` spend outside the spans within them is `other`: bookkeeping, thread start-up and the like. When a query
writes a file, `other` also has the wait for the disk before the finished file gets its name (`--no-fsync` skips it).

```
io     200 GET + 0 PUT, 45.7 MB; avg acquire 0.0 ms, ttfb 22.5 ms, body 0.3 ms
       150 reused / 50 new connections, 0 retries, 0 errors, peak 50 in flight
       coalescing: 400 chunk ranges -> 200 merged (2.0x) -> 200 requests
prune  row groups: 200 total, 0 skipped, 0 full match
scan   6 workers: user 189.9 ms, sys 45.1 ms, 29607 minor faults
engine parse 5.39 decode 683.94 (wall 514.99) eval 0.29 ms
       agg 0.00 encode 184.45 ms
```

`io` is there only if something went to S3 or Azure Blob. `ZPQ_S3_IN_FLIGHT` sets how many reads may be under way at
once (default 64 outside Lambda, 8 on arm64 Lambda, 16 on x86_64 Lambda).

`prune` counts row groups: all of them, those that statistics, a Bloom filter or a dictionary ruled out, and those whose
statistics prove that the filter keeps every row. Those ruled out by a dictionary are named again in parentheses.

`engine` prints the sums behind `--summary=json`'s `wall_ms` and `worker_ms` fields in **milliseconds** in text output
and **nanoseconds** in `--profile-summary=json`. They are taken from the very timestamps the engine uses, so they match;
`decode` is time summed over workers and `wall` the scan's elapsed time.

`--profile-summary=json` prints the same as one JSON object (`total_ns`, `idle_ns`, `threads`, `events`, `dropped`,
`event_cap`, `cpu`, `meta`, `phases`, `engine`, plus `prune` when row groups were looked at, `io` when remote requests
ran, `workers` when scan workers ran, and `cpu.ledger_limit` when there is a limit; all times in nanoseconds), for
scripts that compare runs.

## On Lambda

Add `"profile": true` to the request: the response gains a `"profile"` member with the JSON summary, a few KB however
large the query (which is cut to 512 bytes). Add `"profile_url": "s3://bucket/key.json"` to
also upload the full trace there (it implies `profile`); the response then carries
`"profile_trace": {"url": ..., "bytes": N}`, or `{"url": ..., "error": ...}` if the upload failed, which does not fail
the query. The trace replaces what is at that address, so an input or `output_url` there is refused
(`ProfileUrlConflict`). An answer that would get too long with its summary has `"profile_omitted": true` instead. See [lambda_requests.md](lambda_requests.md).

## What a profile contains

Treat a trace like the query that made it. Its spans name no file and no column. The trace records the command line as
typed (CLI) or the request body (Lambda, up to 4 KB, with inline SAS tokens redacted), the zpq version, and the
machine's CPU count and memory. It reads no credentials and no row values, but anything written into a path or the query is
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
zpq profile: 0.77 ms wall, 2 threads, 34 events
  cpu user 0.0 ms, sys 1.0 ms (1.3 cores); 112 minor faults
  rss peak 10 MB (this run), 4 MB at start
  0.7.2 fast x86_64-linux-gnu
  machine  20 CPUs on 20 cores
  workers  20 (used 1), one per core (above 16 CPUs); -j N changes it
  memory   peak 0 MB/13.8 GB, 80% of free; --max-memory SIZE changes it

phase          wall ms   busy ms  share ms  alone ms    spans
  plan            0.23      0.23      0.23      0.23        2
  decode          0.06      0.06      0.06      0.06       11
  filter          0.00      0.00      0.00      0.00        2
  aggregate       0.02      0.02      0.02      0.02        4
  write           0.01      0.01      0.01      0.01        1
  merge           0.01      0.01      0.01      0.01        7
  other           0.45      0.45      0.45      0.45        3
  (idle)          0.00                0.00
  busy: time in the phase summed over threads (page-fault stalls included);
  share: its share of wall time while phases overlap (sums to wall);
  alone: wall time it ran with no other phase (the serial part)

prune  row groups: 2 total, 0 skipped, 0 full match
scan   2 workers: user 0.0 ms, sys 0.0 ms, 21 minor faults
engine parse 0.15 decode 0.06 (wall 0.09) eval 0.00 ms
       agg 0.03 encode 0.00 ms
```

Reading it top down:

- For a file this small one worker is enough, so `workers` says `used 1` of 20. `scan` counts a worker once for each
  step that it worked in: here it read the 2 row groups and then made the answer, so it says 2.
- `other` holds 0.45 ms of the 0.77 ms wall time (thread setup and teardown take much of it for a tiny 3-row file),
  followed by `plan` (0.23 ms) and `decode` (0.06 ms).
- `engine` repeats the same `parse`, `decode` (summed and wall), `eval`, `agg`, and `encode` numbers in milliseconds
  (matching `--profile-summary=json`'s nanosecond fields).

On larger queries, open `trace.json` in Perfetto to see per-worker timelines, thread start-up gaps, and how phases
overlap across workers.
