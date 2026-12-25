# Bloom filters and dictionaries

Overview of split-block Bloom filter and dictionary pruning and writing. The full reference is [bloom_filters.md](bloom_filters.md).

Statistics cannot prune an `=` or `IN` on a column whose values span its whole range in every row group, such as an
ID, a UUID or a trace key. Two structures can: a column chunk's split-block Bloom filter, and the dictionary of a chunk
whose every data page is dictionary-encoded. zpq reads both, for the row groups statistics keep and the literals they
leave open, and skips a row group that neither could contain. Neither has false negatives, so a skipped row group never
held a match; `--scan-all` turns both off along with statistics.

On S3 and Azure Blob Storage, the filters are fetched while the read is planned, in as few requests as a cost model over
the connection pool finds fastest, as whole filters or as just the 32-byte blocks the literals select. When the first
eight row groups' filters prune too few to pay for the rest, the rest are left unread. On the 0.6 engine path
(top-level `row_groups`), a warm Lambda keeps whole filters keyed by the object's ETag; on the 0.7.0 default engine, a
warm Lambda caches footers and tails only.

Newly encoded, fully dictionary-encoded chunks receive a split-block Bloom filter automatically at FPP 0.01
(`--no-bloom-filters` disables automatic creation). Explicit filters on any supported column (or with a custom FPP) are
requested per column:

```bash
zpq query events.parquet -o compacted.parquet --bloom-filter trace_id --bloom-filter user_id:0.001
```

Each filter is sized from the chunk's values at the false-positive probability given (default 0.01) and placed after
the row groups, as the spec lays them out. A byte copy keeps the filters its source already has, for every column it
copies; a re-encoded column gets an automatic filter if fully dictionary-encoded, or an explicit filter when requested
with `--bloom-filter`. See [docs/bloom_filters.md](bloom_filters.md).
