# Profiling a query

Quickstart for per-thread Perfetto traces and stderr summaries. The full guide is [profiling.md](profiling.md).

`--profile` writes a per-thread trace of a query that opens in [Perfetto](https://ui.perfetto.dev), and `--profile-summary`
prints the phase digest to stderr. With `--summary=json`, use `--profile-summary=json` (plain text `--profile-summary` is
refused alongside `--summary=json`); both reuse the same monotonic clocks with zero per-tile cost when profiling is off.

```bash
zpq query data/lineitem.parquet --aggregate 'sum(l_extendedprice * l_discount) AS revenue' \
  --filter "l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01'" \
  --profile trace.json --profile-summary
```

On the 0.7.0 spine engine (`meta.engine == "spine"`), traces and summaries record the phases the engine measures directly:
`query`, `parse_query`, `plan`, `scan`, `scan_worker` (per-thread CPU and page faults), `decode`, `filter`, `aggregate`,
`merge`, `finalize`, `phase_wait`, `encode`, `copy_rg`, `sink_write`, `footer_write`, process CPU/RSS, `cpu.ledger_peak`
(maximum across all attempts, including failed retries), `cpu.ledger_limit` (when bounded), answering-attempt logical
row-group pruning totals (`prune.row_groups`, `prune.skipped`, `prune.full_match`, `prune.dict_pruned`), and for S3 and
Azure Blob requests `http_get` and `plan_ranges`, and for remote writes `upload_create`, `upload_wait`,
`upload_complete` and `http_put`.

Fields the spine engine does not measure separately are omitted from both text and JSON (never reported as `0`): per-page
`decompress`, per-`column_chunk` / `top_chunks`, local-reader `io` breakdowns, `zstd_plan`,
`prune.skipped_by` / page-pruning counts, `engine.read_ns`, `peak_buffered_bytes`, and unset S3 preconnect fields.

`zpq-lambda` and `libzpq` run SQL and ordinary queries on the 0.7.0 spine engine as well (only JSON `join` requests and
legacy worker requests carrying `row_groups`, `plan`, or original aggregate worker operations use the 0.6 engine).
`"profile": true` (summary in the response) and `"profile_url": "s3://..."` (full trace uploaded) report the fields of
whichever engine ran the request; see [profiling.md](profiling.md).

Frame pointers are on in both binaries, so `perf record --call-graph=fp` gives usable stacks; `just flamegraph <zpq args>`
and `just flamegraph-bpf` write a flamegraph SVG.
