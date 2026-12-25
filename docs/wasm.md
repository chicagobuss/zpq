# Browser reactor

`zpq-wasm` is zpq as a WebAssembly module: a page hands it the bytes of a Parquet file and a SELECT, and gets rows back.
It reads no files and opens no connections. Build it with Zig 0.17.1:

```
zig build zpq-wasm -Dtarget=wasm32-wasi -Doptimize=ReleaseFast
zig build zpq-wasm -Dtarget=wasm32-wasi -Dcpu=baseline+atomics+bulk_memory -Dwasm-threads=true -Doptimize=ReleaseFast
```

The first is for one thread, the second for up to eight. Both install `zig-out/bin/zpq-wasm.wasm`, so move the first
one away before you build the second.

## Asking

`zpq_run(file, file_len, request, request_len)` answers one request. `file` is the Parquet file, the request is JSON:

```json
{"sql": "SELECT city, count(*) AS n FROM input GROUP BY city ORDER BY n DESC LIMIT 10", "threads": 4}
```

| Field | Meaning | Default |
|---|---|---|
| `sql` | A SELECT over the table `input`, which is the file | required |
| `threads` | 1 to 8. The module for one thread takes only 1 | 1 |
| `max_memory` | What the query may hold, in bytes, up to 512 MiB | 256 MiB |

Use the CLI's SELECT syntax for one Parquet file, including joins of `input` with itself, windows,
`WITH`, set operations and whole rows. The result must fit the response budget and be writable as NDJSON.
The module has no other input files and cannot write a Parquet file.

It returns 0 for an answer, 1 for an error, and -1 if there was no memory left even for the error. Read the response at
`zpq_response_ptr()`, `zpq_response_len()` bytes long:

```json
{"ok":true,"ndjson":"{\"city\":\"Oslo\",\"n\":12}\n"}
{"error":"ExpectedInputTable"}
```

`ndjson` has one JSON object per line, written like the CLI's `--format jsonl`.

## Memory

`max_memory` covers what the query holds, including parsing the SQL. The file is yours and doesn't count. The response
has the same limit again for itself, so a query that returns too many rows stops with `ResultTooLarge` instead of using
up the page's memory. Add a `LIMIT`, or aggregate.

Get memory for the file and the request from `zpq_alloc(len)` (0 means there is none) and give it back with
`zpq_free(ptr, len)`, with the same length. Don't free the response: it stays valid until the next `zpq_run`. Run one
request at a time.

## Errors

| Error | What to do |
|---|---|
| `ExpectedInputTable` | The table is called `input` |
| `NotParquet` | The bytes aren't a Parquet file, or only a part of one |
| `BadThreadCount`, `BadMaxMemory` | Use 1 to 8 threads, and 1 byte to 512 MiB |
| `ThreadsUnavailable` | Load the module with threads, or ask for one |
| `ExceededMemoryBudget` | Raise `max_memory`, or ask for less |
| `ResultTooLarge` | Return fewer rows |
| `QueryTooDeep`, `ExpressionTooDeep`, `FilterTooDeep` | Nest less: the limits are the same as in the CLI |

Every other name means the same as in the CLI.

## Setting it up

Both modules are WASI reactors: call `_initialize` once before anything else. The serial module exports `memory`.
The threaded module exports `wasi_thread_start` and `zpq_pool_threads` (which counts all threads retained by the pool,
including idle ones, and can exceed the number requested for one query), and imports `env.memory` (a shared
`WebAssembly.Memory` with `initial: 512` and `maximum: 16384` pages) and `wasi.thread-spawn`, which has to start
`wasi_thread_start` in a worker. Browsers allow shared memory only on a page that is cross-origin isolated (the COOP and
COEP headers).

## Testing

```
zig build wasm-compile
node tools/wasm-spine-smoke.mjs --native zig-out/bin/zpq --serial serial.wasm --threaded threads.wasm
```

`zig build wasm-compile` type-checks both serial and threaded modules for `wasm32-wasi`. The smoke script compares the
modules' answers with a native `zpq` on the fixtures in `ci/fixtures/parquet`, with 1 to 8 threads and under small
memory limits. A module built with `zig build zpq-wasm-spine -Dtarget=wasm32-wasi` also exports `zpq_spine_run`, which
takes several files and formats `"explain"`, `"jsonl"`, `"json"`, `"csv"` and `"parquet"` (not `"arrow"`); it is there
for this test and isn't an interface to build on. The test runs in Node, so test a page's own workers and headers in a browser.
