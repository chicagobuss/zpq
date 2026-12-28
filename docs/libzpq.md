# libzpq: zpq behind a C ABI

`libzpq` runs zpq queries in-process. It takes the zpq Lambda's JSON request and returns the Lambda's JSON response.
A long-lived process, such as a service, a notebook or a benchmark harness, keeps one context open, so S3 connections
and parquet footers stay warm between queries and no process starts per query. Its answers are the CLI's, byte for byte
(see Tests).

## Quick start

C:

```c
#include <stdio.h>
#include <string.h>
#include "zpq.h"

int main(void) {
    zpq_ctx *ctx;
    char *err = NULL;
    if (zpq_open("{\"max_memory\": \"4GB\"}", &ctx, &err) != ZPQ_OK) {
        fprintf(stderr, "zpq_open: %s\n", err ? err : "out of memory");
        zpq_free(err);
        return 1;
    }
    const char *req = "{\"inputs\": [\"data.parquet\"], \"aggregate\": \"count(*) AS n\"}";
    char *resp = NULL;
    int rc = zpq_run(ctx, req, strlen(req), &resp, NULL);
    if (rc == ZPQ_OK) printf("%s\n", resp); /* the Lambda's response, an {"error": ...} one included */
    else fprintf(stderr, "zpq_run: %s: %s\n", zpq_strerror(rc), resp ? resp : "");
    zpq_free(resp);
    zpq_close(ctx);
    return rc == ZPQ_OK ? 0 : 1;
}
```

```sh
zig build libzpq -Doptimize=ReleaseFast --prefix /usr/local   # installs lib/libzpq.so, lib/libzpq.a, include/zpq.h
cc -o q q.c -lzpq
```

Python (`python/zpq.py`, a ctypes binding with no compiled extension):

```python
import zpq
with zpq.Zpq(max_memory="4GB") as z:
    r = z.run({"inputs": ["s3://bucket/lineitem/*.parquet"], "aggregate": "count(*) AS n"})
    print(r["agg"])
```

## SQL

`zpq_run` also accepts `{"sql":"SELECT ... FROM 'data.parquet'", "parallelism":3}`. It uses the CLI's SQL
frontend, binder, planner, path expansion (local and S3 globs), multi-stage execution (CTEs, derived tables, set
operations, and window functions), and NDJSON serializers. SQL runs in memory, without
scratch files. Successful responses are
`{"ok":true,"ndjson":"{\"n\":42}\n"}`: the decoded `ndjson` string is byte-identical to the CLI's stdout for
that SQL and options. Empty results carry an empty string. When the answer has DECIMAL columns, the response also
names them, `"decimal":["price","total"]`; a structured aggregate's response does the same beside its `agg`. These requests use ABI version 1.

```python
with zpq.Zpq(max_memory="1GB") as z:
    rows = z.query("SELECT k, count(*) AS n FROM 'data.parquet' GROUP BY k ORDER BY n DESC LIMIT 10",
                   parallelism=3)
    exact_cli_text = z.query_raw("SELECT count(*) AS n FROM 'data.parquet'")
```

`query()` returns a list of row dicts; `query_raw()` returns exact NDJSON. For columnar results, see Arrow below.
Exact by default: the values of the DECIMAL columns the response names come back as `decimal.Decimal`, every digit
kept (`"83332533333.00"` is `Decimal('83332533333.00')`, not `83332533333.0`), in `query()` rows and in `run()`'s
`agg`; other numbers are int or float as Python's JSON decoder reads them. `decimal=False` returns `float` for
non-zero scale and `int` for scale-0 `DECIMAL`s. `run()` continues to return the response envelope, including for SQL.

SQL excludes the structured fields `inputs`, `s3_url`, `filter`, `columns`, `select`, `aggregate`, `group_by`,
`column_order`, `output_url`, `output_codec`, `parquet_version`, `compress_priority`, `bloom_filters`,
`row_group_size`, `row_group_bytes`, `row_groups`, and `plan` (null counts as absent).
`parquet_version` is `"v1"` or `"v2"` (default); it selects the value-encoding profile for newly encoded
pages and the footer version. With `"v1"`, ordinary columns are re-encoded (only copy-only columns stay copied);
v1 is not a strict Parquet 1.0 file.
Automatic dictionary Bloom filters default on; `"bloom_filters_enabled": false` opts out.
Explicit `bloom_filters` specifications still apply, and copied source filters are preserved.
`parallelism` is a nonnegative integer (0 chooses automatically). Common options remain available: `max_memory`,
`budget_wait_ms`, `ordered`, `scan_all`, `trust_stats`, `cache`, `profile`, and `profile_url`. `profile_url` takes an
S3 or Azure Blob URL. A local path doesn't fail the query, but no trace is written, and `profile_trace` in the response
says `"error":"BadProfileUrl"`. `ordered` and `cache` have no effect (local reads always go through the page cache).
Shutdown has the existing semantics: queued queries are refused; running queries finish. No per-query cancellation API
exists.

SQL failures use the existing `ZPQ_OK` plus error envelope contract. Parser/binder/engine errors carry
`"error":"engine"`, `"reason"`, and `"message"` with the CLI's diagnostic text; the existing column/input details
remain available. SQL and structured fields together yield `ConflictingSqlFields`, SQL and `plan` together
`ConflictingPlanFields`. The shared library
always includes SQL, even with `-Dsql=false` (which controls the CLI and the Lambda).

Each context retains its executor, allocator and S3/metadata pools. Each SQL request owns its parsing arena and result
buffers, which are released on success or failure; no SQL state survives into another request. Calls may overlap.

## Build and install

```sh
zig build libzpq -Doptimize=ReleaseFast [-Dtarget=...] [--prefix DIR]
# DIR/lib/libzpq.so (libzpq.dylib on macOS), DIR/lib/libzpq.a, DIR/include/zpq.h; DIR defaults to zig-out
```

| `-Dtarget=` | library | needs at run time | status |
|---|---|---|---|
| (native, Linux x86_64 glibc) | `libzpq.so` | libc.so.6 and libm.so.6, at the host's glibc version | built and tested: C ABI, ASan, leak loop, Python, differential |
| `x86_64-linux-gnu.2.28` | `libzpq.so` | glibc ≥ 2.28 (libc, libm, libpthread, libdl) | built; C ABI test run |
| `aarch64-linux-gnu.2.28` | `libzpq.so` | glibc ≥ 2.28 (libc, libm, libpthread, libdl) | built; native `libzpq` shard runs in CI |
| `x86_64-linux-musl` | `libzpq.so` | musl's libc.so | built; C ABI test run on Alpine 3.24 |
| `aarch64-linux-musl` | `libzpq.so` | musl's libc.so | cross-built, exports checked |
| `aarch64-macos` | `libzpq.dylib` | libSystem; macOS ≥ 15 by default | built; native `libzpq` shard runs in CI |
| `x86_64-macos` | `libzpq.dylib` | libSystem; macOS ≥ 15 by default | cross-built, exports checked; not run |

A native build links against the host's glibc and may need that version or later. For a library to ship to other
machines, name the oldest glibc in the target, as above (`x86_64-linux-gnu` alone defaults to Zig 0.17.1's glibc 2.31). On macOS the
oldest release goes in the target the same way (`-Dtarget=aarch64-macos.13.0`); the default is the toolchain's.
Windows is not built.

- The library carries everything it links: BoringSSL, the codecs and libc++. At run time it needs the system C
  library alone, as in the table. It needs no TLS, codec or C++ library from the system.
- On Linux it exports the eight `zpq_*` functions and nothing else, under the symbol version `LIBZPQ_1`
  (`src/libzpq/libzpq.map`; `nm -D --defined-only libzpq.so` lists them). Its BoringSSL cannot collide with a host's
  own OpenSSL, such as the one a Python process loads.
- On macOS, which has no version script, every archive the dylib links is compiled with hidden symbols, so it exports
  the eight functions too. It adds only what a Mach-O library always carries (`__mh_dylib_header`, `__dso_handle`) and
  libc++'s weak `operator new` and `operator delete`. dyld coalesces weak definitions across a process, so a C++
  host's and libzpq's allocations may bind to either copy; both allocate with `malloc`, so that is harmless. A host
  that replaces `operator new` and `operator delete` will see its replacements used inside libzpq too.
- The shared library's BoringSSL is compiled from source, position-independent, because the pinned prebuilts the
  CLI and Lambda link are not. That makes the first build slower.
- `libzpq.a` holds zpq's own objects. A static link must add the codec, BoringSSL, liteparser and libc++ archives
  the build produces; prefer the shared library.

## The C ABI (`include/zpq.h`)

| function | returns | the caller owns | threads |
|---|---|---|---|
| `int zpq_open(const char *options_json, zpq_ctx **out_ctx, char **out_error)` | a status | `*out_ctx` until `zpq_close`; `*out_error` (free with `zpq_free`) | any thread, any number at once |
| `int zpq_run(zpq_ctx *, const char *request_json, size_t len, char **out_json, size_t *out_len)` | a status | `*out_json` (free with `zpq_free`) | any number at once on one context |
| `int zpq_run_arrow(zpq_ctx *, const char *request_json, size_t len, struct ArrowArrayStream *out_stream, char **out_error)` | a status | the stream and optional error (free with `zpq_free`) | separate streams may run concurrently; serialize callbacks on each stream |
| `void zpq_free(char *)` | | | any thread |
| `void zpq_shutdown(zpq_ctx *)` | | | any thread, any number of times |
| `void zpq_close(zpq_ctx *)` | | the context is gone when it returns | once per context, when no other call can start |
| `int zpq_abi_version(void)` | `1` | | any thread |
| `const char *zpq_strerror(int)` | a static string | nothing: never free it | any thread |

libzpq keeps no pointer to anything the caller passes in once the call returns: a request need not outlive its call,
nor be NUL-terminated (only `len` bytes are read).

**Status codes** (`zpq_status`, stable: a value never changes meaning, new ones are only added):

| code | value | meaning | message |
|---|---:|---|---|
| `ZPQ_OK` | 0 | `zpq_open`: the context is in `*out_ctx`. `zpq_run`: a response was produced, **including** a query that failed (bad SQL, a missing column, an S3 403, a refused memory budget): an `{"error": ...}` document exactly as the Lambda returns it | the response |
| `ZPQ_EINVAL` | -1 | the call itself was malformed: a NULL context or output, a NULL request with `len > 0`, a length too large, bad `zpq_open` options | `{"error":"invalid_argument","reason":...}` |
| `ZPQ_ENOMEM` | -2 | out of memory before a result could be built | none |
| `ZPQ_ECLOSED` | -3 | `zpq_shutdown` or `zpq_close` has been called on this context | `{"error":"closed","reason":"Closed"}` |
| `ZPQ_EINTERNAL` | -4 | a failure that is not the caller's: a thread that would not start, a pool or TLS set-up | `{"error":"internal","reason":...}` |

Every output pointer given is cleared before anything else. On a non-OK status `*out_ctx` is NULL, and the message
(when the caller asked for one and it could be built) is in `*out_error` / `*out_json`, to free with `zpq_free`;
`*out_len` describes responses only and stays 0.

**Options** (`zpq_open`, a JSON object; NULL or `""` for the defaults; an unknown option is `ZPQ_EINVAL`):

- `"max_memory"`: the context's ceiling on its queries' declared budgets (see Memory): bytes, or a size string
  (`"4GB"`). Default: the memory available, the CLI's default budget.
- `"keep_memory"`: how much of the memory that queries free may stay for the next one while none runs (see
  [Memory between queries](#memory-between-queries)): bytes, or a size string. At most `max_memory`. Default: 256 MiB,
  or a quarter of `max_memory` if that is less.
- `"budget_wait_ms"`: how long a query waits for its memory budget when its request names no `budget_wait_ms`.
  Default: as long as it takes.
- `"max_expression_depth"`: how deep a SQL query's expressions may nest, as DuckDB counts them (its
  `max_expression_depth`; default 1000), a whole number from 1; anything else, a string or 0 or a negative number, is
  `ZPQ_EINVAL`. It is the context's setting, never a request's: a request that names it is skipped like any unknown
  field. A deeper query answers `{"error":"engine","reason":"QueryTooDeep","message":...}` with its own depth and this
  option's name. It matters only for a long chain of constants that a column or an aggregate is compared with, in
  `WHERE`, `ON`, `HAVING`, `QUALIFY`, `CASE WHEN` or `FILTER`; the other limits stay as they are.
  [capabilities.md](capabilities.md), "Expression depth", has them all.
- `"preconnect"`: `true` opens connections to the S3 endpoint now, as the Lambda does during init, so the first
  queries find them ready: `ZPQ_S3_PRECONNECT` of them (default 4, at most 8), one thread each, after resolving the
  endpoint on the calling thread. Without S3 credentials in the environment it does nothing; failures are ignored
  and the queries connect on their own. A `zpq_close` while handshakes are still in flight waits for them, at most
  about one second. Default: `false`, so a host that never reads S3 opens no connections.

**Requests and responses.** The Lambda's request (see [lambda_requests.md](lambda_requests.md)): `inputs`, `filter`,
`aggregate`, `group_by`, `select`, `columns`, `output_url`, `output_codec`, `max_memory`, `budget_wait_ms`,
`bloom_filters`, `profile` and the rest. Inputs and `output_url` may be local paths, S3 URLs or Azure Blob
URLs. A request must aggregate (`aggregate` / `group_by`), write (`output_url`) or run a query ([`sql`](#sql), instead
of `inputs`). With an input alone, it answers `{"error":"bad_request","reason":"NoOperation"}`.

Local `output_url` files are staged in an exclusive sibling temporary file and renamed only after a successful write.
Failures preserve an existing target and remove staging files. The JSON request accepts `"fsync": true` or
`"fsync": false` to control syncing the output data before rename (the CLI equivalents are `--fsync` and `--no-fsync`).
Syncing is on by default; use `"fsync": false` or `--no-fsync` to opt out. On Linux, large Parquet writes also start
writeback in roughly 64 MiB ranges while later output is encoded. This hint does not wait for completion; the final
data sync remains the fence. This applies to local files; remote output and standard output do not use this option.
When `fsync` is enabled, the parent directory is also synced after the atomic rename on POSIX systems.

## Threads and contexts

- Any number of `zpq_run` calls may run at once on one context, from its first call on: `zpq_open` sets the pool up
  before returning. Each query runs on the caller's thread when its stack has at least 4 MiB available (Linux and
  macOS; smaller caller stacks run on an 8 MiB worker thread) and dispatches scan work onto its own worker threads,
  sharing the context's S3 connection pool and footer cache. The `"pool"` member of a response then reports the pool's running totals.
- Closing is two steps, because `zpq_close` frees the context and no call may start once it has begun:
  1. `zpq_shutdown` refuses new calls and wakes the queries still waiting for their memory budget; both return
     `ZPQ_ECLOSED`. The context stays valid, so threads that are about to call get that status instead of touching
     freed memory. It returns at once, and may be called again.
  2. Once the host's own calls have all returned, `zpq_close` ends the open Arrow streams, waits for any query still
     running and frees the context.

  The Python binding's `close` does both for its callers.
- Neither step cancels a running query: it runs to its end. One stalled on S3 ends only by the S3 timeouts
  (`ZPQ_S3_CONNECT_TIMEOUT_MS`, `ZPQ_S3_HANDSHAKE_TIMEOUT_MS`, `ZPQ_S3_FIRST_BYTE_TIMEOUT_MS`,
  `ZPQ_S3_IDLE_TIMEOUT_MS`: 5, 5, 10 and 10 s by default) over its retries, which can hold `zpq_close` for a minute
  or more. A host that needs a faster shutdown can lower those timeouts.
- One context per process is the intended use. Several work: SIGPIPE/SIGIO handler installation is reference-counted,
  so contexts can close in any order.
- Open the context after a `fork`, not before: its threads don't exist in the child process.

## Memory

A context's `max_memory` is a ceiling on the **budgets its queries declare**, not on the memory they use. Each query
reserves its budget before it starts: its request's `max_memory`, else the whole ceiling (so one query alone runs as
`zpq query` would, and queries that name no budget run one at a time). It returns the budget when it ends. Arrow streams
share the ceiling: see [their memory](#memory-for-streams).

- Reservations are granted in arrival order: a query waits while any query that arrived before it is still waiting,
  so a large query is never starved by small ones.
- A request asking for more than the ceiling is refused at once: `{"error":"budget","reason":"OverCeiling",...}`.
  A `max_memory` of 0 is refused as a bad request.
- A wait longer than `budget_wait_ms` (the request's, else the context's) ends with
  `{"error":"budget","reason":"WaitTimeout",...}`.
- Without a `budget_wait_ms`, a query waits as long as it takes for others that run, but not for Arrow streams that
  nobody reads: after 30 s it ends with `{"error":"budget","reason":"StreamsHoldMemory",...}`.

**What a budget limits.** Queries use the CLI's working-memory budget: decoded row groups, GROUP BY tables,
read-ahead, merge and answer buffers, and encoded output draw from one ledger. A query that does not fit retries
narrower paths and otherwise returns an error; a flat row group can be decoded in slices. A query needs at least one
page of each column that it reads, so with many columns or large pages a small budget can be too little even with a
`LIMIT`. The binary, thread stacks, mapped input and what the allocator keeps back aren't part of the budget and come on
top (see `--max-memory` in [capabilities.md](capabilities.md)).

Aggregation state, DISTINCT sets and string arenas draw from this budget. Leave headroom in the host; use a cgroup
`memory.max` for a hard ceiling. The context's reservation ceiling is not a process memory limit.

Outside the ceiling altogether:
- what the context keeps until `zpq_close` of the objects in S3 or Azure that its queries read: footers with the page
  index and whatever else came along, whole [Bloom filters](bloom_filters.md), and objects of up to 1 MiB as a whole.
  All of it together takes up to a sixteenth of the ceiling (at most 256 MiB), as in a warm Lambda. When that is full,
  small objects go first, then filters and page indexes, and footers last. Each query asks the store whether an object
  is still the same, by its strong ETag, and of any other version nothing is used;
- local inputs, which are memory-mapped: their pages count in the process's resident memory (and in a cgroup's
  memory use) while a query reads them, as page cache the kernel can reclaim.
- an answer returned in the response (SQL rows, GROUP BY rows), built once, at most the request's
  `max_result_bytes` bytes: by default the larger of the query's budget and 1 GiB, so a budget sized for the scan
  does not refuse an answer the host can take. A profile that doesn't fit beside the answer is left out
  (`"profile_omitted":true`). Past it the response is
  `{"error":"result_too_large","reason":"ResultTooLarge","max_result_bytes":N,"hint":...}`: raise
  `max_result_bytes` or, for a request without `sql`, write the answer to `output_url`.

### Memory between queries

The system clears each page of memory that it hands out, which takes a good part of a short query's time. So on Linux, a
query keeps blocks of 1 MiB and more that it frees and uses them again. Together with what it holds, they are never more
than it held already at its most, so they change neither its budget nor which queries fit.

When the last running query ends, they go back to the system, but for `keep_memory`. That makes many queries faster in a
process that runs one after another. It costs up to that much memory while the process is idle, and a small query can
then take up to that much more than it would alone. Set it to 0 in a program that runs a query now and then and needs its
memory for other things. `zpq_close` gives it all back. With several contexts in a process, their values add up.

The C heap is the host's and keeps memory of its own, which this option doesn't change.

## What libzpq does to the process

- **Signals.** While a context is open, SIGPIPE and SIGIO have no-op handlers (Zig's `std.Io.Threaded`), so a
  closed socket fails a write instead of killing the process; the previous handlers are restored when the last context
  closes. If the host installs its own while a context is open, they stay, also when more contexts open or close.
- **Alternate signal stack.** In `Debug` and `ReleaseSafe` builds, threads zpq starts install Zig's alternate signal stack (256 KiB each). Under
  AddressSanitizer, set `ASAN_OPTIONS=use_sigaltstack=0`, or ASan tries to unmap that stack as its own when the
  thread exits.
- **File descriptors.** A query holds one descriptor per local input until it ends, so it reads the file it opened
  even if another is renamed over the path, and fails with InputChanged if that file is cut or rewritten in place.
  Once half the soft `RLIMIT_NOFILE` is in use, further inputs give theirs back after mapping and are checked by
  their path instead, so a glob of any size reads. libzpq leaves the limit to the host; the CLI and the Lambda raise
  their soft limit to the hard one.
- **Environment.** Each call reads the process environment as it is called: S3 credentials, endpoint and region, as
  the CLI reads them. Don't change it with `setenv` while a call runs. A cleared environment (`clearenv()`) is an
  empty one.
- **Process-wide state.** Beyond the context, process-wide state is limited to caches initialized once and then only read
  (TLS client contexts / CA stores, hardware cache topology, and io_uring/gzip-backend probes) plus the reference-counted
  SIGPIPE/SIGIO handlers and the SIGBUS guard table below.
- **Local files are memory-mapped.** A local input is read through `mmap`. `local_fs.mapFile` installs a SIGBUS guard
  covering up to 512 active mappings; if another process truncates a guarded file while a query reads it, the query
  fails cleanly with `InputChanged` / `SourceChanged` instead of crashing the host process. Even so, write a new file
  and rename it rather than rewriting inputs in place. S3 and Azure inputs are unaffected.
- **Failures.** A bad request, a bad or hostile file, or a failing or hostile network peer is an error response, never
  a crash: the paths a request reaches are audited for panics, and the footer, page decoding and the expression and
  filter parsers are fuzzed. A broken internal invariant still aborts the process with a message, as it would the
  CLI; libzpq never unwinds into the caller. Build it `ReleaseSafe` to keep those checks, `ReleaseFast` for speed.

## Stable and experimental

Stable: the seven non-Arrow functions, their signatures and ownership, the status codes and their meanings, the option names, and
the request and response schema the Lambda documents. ABI version 1 only grows: new options, request fields and
status codes may be added.

Experimental: the Arrow stream interface, the SQL request and response shapes (no stability guarantee), the `"pool"` and `"profile"`
members of a response (their fields may change), the Python binding's API, and the HTTP service. The memory ceiling
bounds declared budgets only, and does not count the context's caches (see Memory).

## Python

`python/zpq.py` loads `$ZPQ_LIB`, else `libzpq.so` (`libzpq.dylib` on macOS) next to it, in `../zig-out/lib`, or on
the loader path. `zpq.Zpq(max_memory=None, library=None, *, preconnect=False, budget_wait_ms=None, max_expression_depth=None, keep_memory=None)`
opens a context.
A process loads libzpq once: `library`, the path to it, counts for the first `Zpq` and is ignored after that.
`run` returns the response as a dict and raises `zpq.ZpqError` on an `{"error": ...}` response, unless `check=False`;
a refused call raises `ValueError`, `MemoryError`, `zpq.ZpqClosed` or `RuntimeError` with its reason. ctypes releases
the GIL during the call, so threads run queries in parallel. `close` refuses new calls and ends those still waiting
for their memory budget (both `zpq.ZpqClosed`), then waits for the running ones, so the C context is never freed
under a running query. It ends the Arrow streams that are still open, so an exception inside `with zpq.Zpq() as z:`
always gets out.

`python/zpq_service.py` is a stdlib HTTP service: one process and one context, with a thread per request. Its
`--max-expression-depth N` is the operator's setting for how deep a SQL query's expressions may nest (the context's
`max_expression_depth` option); a request cannot change it.

```sh
ZPQ_LIB=zig-out/lib/libzpq.so python python/zpq_service.py --port 8099 --max-memory 4GB
curl -s localhost:8099/query -d '{"inputs": ["data.parquet"], "aggregate": "count(*) AS n"}'
```

`POST /query` answers 200 with a response, or 400 with an `{"error": ...}` one; `GET /health` answers
`{"ok": true}`.
- A missing `Content-Length` answers 411; one that is not a non-negative integer, 400; one over 16 MiB, 413. Each of
  these is answered without reading the body, and closes the connection.
- On shutdown (Ctrl-C, or `server.shutdown()` then `zpq_service.stop(server, z)` when embedded), the service:
  - stops accepting;
  - ends idle keep-alive connections;
  - joins every request thread, so queries in flight finish and answer;
  - only then frees the context.

  A call reaching the context after that answers 503 `{"error":"shutting_down"}`.

## Tests

`tests/libzpq/run.sh` builds the library and the binaries (ReleaseSafe by default; `OPTIMIZE=` changes it) and runs:

- `tests/libzpq/test_abi.c`, the C ABI end to end:
  - options and their refusals, the round trip, a write read back, error responses, and every refused call's
    status, message and cleared outputs;
  - 16 threads × 40 mixed calls on one context, each answer checked, on a warm context and on 8 fresh ones whose
    first calls all start together;
  - queries whose budgets add up past the ceiling, all answered; close and shutdown while queries wait for their
    budget;
  - 1,000 open/run/close cycles, and resident memory over 10,000 calls (the second half must not grow it);
- the same program under AddressSanitizer (and LeakSanitizer on Linux), with `LOOP` scaled to a tenth of the calls (the system compiler builds
  it; `zig cc` has no sanitizer runtime);
- `tests/libzpq/test_python.py`: the binding, its options and queued budgets, 480 calls from 16 threads, and the
  HTTP service. It also checks `close` and service shutdown with a query in flight and a keep-alive connection idle
  (no request thread may still run when the context closes), and malformed `Content-Length` values;
- `tests/libzpq/differential.py`: the differential corpus (`tests/libzpq/corpus.py`) through libzpq, the CLI and the
  Lambda. Every filter × projection and filter × select writes the same file, byte for byte, and every
  filter × aggregate gives the same `"agg"` text.

`tests/libzpq/sql_differential.py` compares SQL NDJSON bytes at `-j1/3/16`, mixes 1,000 queries in one context
with RSS checks, compares CLI error messages, and overlaps successful and failed SQL on 16 caller threads.
Set `ZPQ_CLICKBENCH` to the sub1 parquet path and `ZPQ_CLICKBENCH_QUERIES` to the ClickBench queries.sql to
include its 20-query slice alongside the 30+ (32) study shapes. `run.sh` invokes `test_abi.c`, `test_python.py`,
`test_arrow.c`, `differential.py`, `sql_differential.py`, and `arrow_answers.py` (names, types and DuckDB's rows of
Arrow streams, by SQL and by the fields of a request).

## Arrow C stream results

`zpq_run_arrow(ctx, request, len, &stream, &error)` selects a columnar answer instead of JSON. It is an additive
symbol in `LIBZPQ_1`; ABI version 1's existing functions and status codes retain their meanings. The request uses
the existing SQL or structured `inputs`/`columns`/`select`/`filter`/`aggregate`/`group_by` fields. `output_url` and
`profile_url` conflict with Arrow (`ArrowOutputUrlConflict`, `ArrowProfileUrlConflict`), and `profile` has no effect. The engine's projection, predicates, ordering, limits, and aggregate implementations are shared with
the JSON path. Neither Arrow C++ nor Arrow Java is linked into libzpq.

The public header contains the canonical [Arrow C Data](https://arrow.apache.org/docs/format/CDataInterface.html)
and [C Stream](https://arrow.apache.org/docs/format/CStreamInterface.html) structures and guards. The caller owns
the base stream structure. A successful call returns a live stream; query errors are delivered through its
callbacks, including errors before the first batch. Call-level errors use `zpq_status` and an optional
`zpq_free`-owned diagnostic. Stream callbacks use platform errno values and `get_last_error`, with EOF represented
by success and a null array release callback. Failure after a batch leaves that batch valid.

Serialize all callbacks on one stream. Separate streams run concurrently on libzpq threads with 8 MiB stacks.
Release each stream, before or after closing its context. Closing the context ends the streams whose last batch isn't
made yet: reading on is an error then (`"reason":"Closed"`), never an early end, and what you have read stays valid.
Early release cancels production and joins the producer. While the engine computes, as in a sort before its first batch,
releasing and closing wait until it has a batch or is done, and active I/O still obeys the normal S3 timeouts.

Schemas and batches have independent storage and release callbacks and may outlive the stream and context. They can be
moved, and their release callbacks may run on another thread. Keep the library loaded until the last callback has run.
Never pass an Arrow structure to `zpq_free`.

`max_result_bytes` caps the cumulative sizes of exported validity, offset, and value buffers, excluding schema and
structure bookkeeping. The default is the larger of `max_memory` (the request's, else the context's) and 1 GiB. A batch
that would exceed the cap fails before it is handed out. Retaining batches holds caller-owned memory; the producer has
one pending batch slot. A batch ends with 65,536 rows, or with the row that brings its values to 1 MiB, so one with
long texts can be larger than that. A stream is for ordinary queries: a request with an `operation` or a `plan`, which
are for workers and their coordinator, is refused with `ArrowOperationConflict`.

### Memory for streams

A stream holds its memory until its last batch is made or it's released, also while it waits for you to read. So a
request without `max_memory` doesn't get all of the context's: the first stream gets half of it, the next one half of
what is left, and so on, but at least 16 MB. If less is left, it waits until an earlier stream ends. That way you can
open several streams and read them in any order, for example to join them in DuckDB. A JSON request beside open streams
gets all that they leave.

Name `max_memory` in a request that needs more than its share, or to give several streams equal parts. In our tests with
4 million rows, reading and filtering ran with 16 MB, a join with 1 million rows with 32 MB, a GROUP BY with 4 million
groups with 128 MB, and a sort of whole rows with 256 MB. If a query can't run with what it has, its error says so. More
than half rarely makes a stream that's alone faster: with 60 million rows and a context of 6 GiB, only a GROUP BY with
15 million groups was slower with half, 0.48 s instead of 0.39 s.

`StreamsHoldMemory` means that a request needs memory that open streams hold, and nobody has read from any of them for
30 s. (With a `budget_wait_ms`, that is how long it waits at most.) The error says how much they hold and how many they
are. Read or release them first, or give each request a smaller `max_memory`.

| Source/result type | Arrow type |
|---|---|
| signed/unsigned annotated integers | same width and signedness |
| unannotated INT32 / INT64 | int32 / int64 |
| FLOAT / DOUBLE | float32 / float64 |
| BOOLEAN | bool, bit packed |
| STRING / ENUM / JSON | UTF-8 |
| a string computed from text (`regexp_replace`, `\|\|`, CASE), as a row, key or min/max | UTF-8 |
| the same if a byte string goes into it | binary |
| `CAST(x AS VARCHAR)`, `decode(x)` | UTF-8 |
| other byte strings | binary |
| DECIMAL(p,s), p ≤ 38 | decimal128(p,s), exact |
| DATE, `make_date(x)` | date32 |
| TIMESTAMP millis / micros / nanos | timestamp with that unit; UTC when adjustedToUTC, otherwise no zone |
| legacy INT96 | timestamp(ns, UTC), refused when outside Arrow's int64 range |
| TIME millis / micros / nanos | time32(ms) / time64(us) / time64(ns) |
| `null_only` | int32 (`"i"`) |
| `INTERVAL`, unsupported nested or logical type, DECIMAL past 38 digits | explicit error (`ArrowLogicalTypeNotSupported` for `INTERVAL`) |

Nulls use validity bitmaps. FLOAT16 follows the engine's existing widening to float64. Aggregate result types use
the same typed columns as Parquet output (including integer overflow refusal and avg_state's separate sum/count
columns). No borrowed query-arena buffer escapes: this path copies numeric values, packs booleans/validity, and
flattens strings into offsets and data. It does not claim zero-copy from the engine. Arrow Java imports those owned
buffers without serializing rows. A future transfer path must detach the owning engine allocation first.

With optional PyArrow installed, `python/zpq_arrow.py` imports the stream with
`pa.RecordBatchReader._import_from_c`:

```python
with zpq.Zpq(max_memory="2GB") as z:
    with z.arrow({"sql": "SELECT * FROM 'input.parquet'"}) as reader:
        table = reader.read_all()
```

The reader also speaks the [Arrow PyCapsule stream protocol](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)
(`__arrow_c_stream__`), so a consumer takes it as it is: `duckdb.register("t", reader)`,
`pa.RecordBatchReader.from_stream(reader)`, DataFusion's `from_arrow(reader)`, Polars' `pl.DataFrame(reader)`. The
consumer reads the batches not yet read, and its EOF or release ends the stream, as `close()` does. Polars'
`pl.from_arrow` reads any stream that is not a PyArrow object as one Series of structs.

`python3 python/check_arrow.py --out /tmp/zpq-arrow-check --clickbench CLICKBENCH_DIRECTORY` checks typed PyArrow results and
NDJSON values at the schema's numeric width, plus retention and refusal behavior. `src/libzpq/test_arrow.c` exercises
early release, partial reads, moved structures, independent result lifetimes, a mid-stream result-cap error, and
closing a context under its streams;
compile it against the built library with `gcc -fsanitize=address`, and run it with the generated
`/tmp/zpq-arrow-check/all_types.parquet`. Use `ASAN_OPTIONS=detect_leaks=1:abort_on_error=1:use_sigaltstack=0`, following
the existing C ABI test's signal-stack convention.
