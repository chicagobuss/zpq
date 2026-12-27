# Bloom filters and dictionaries

Statistics can't rule out a row group for `trace_id = '...'` if every row group has ids from the whole range. A Bloom
filter can, and so can the dictionary of a column whose every page uses it. zpq reads both, and writes the filters:

```bash
zpq query events.parquet -o compacted.parquet --bloom-filter trace_id --bloom-filter user_id:0.001
```

The filters are split-block Bloom filters, as in parquet-format's `BloomFilter.md`. Code: `src/core/parquet/bloom.zig`
(format, probe, builder), `src/engine/read/bloom.zig` (reading and probing) and `src/engine/output/parquet_filters.zig`
(writing).

## What prunes

A row group is skipped when an `=` leaf of the filter cannot match there. Statistics decide first; a leaf they leave
open (neither ruled out nor proven to match every row) is then tested against the chunk's Bloom filter or, for a
chunk without one, against its dictionary. Either can only add a skip: a leaf statistics prove fully matching keeps
its literal everywhere, so neither is consulted for it. `IN` is an OR of `=` leaves and `NOT IN` an AND of `!=` leaves,
so they are put together with AND, OR and NOT; `!=`, ranges and `LIKE` never use membership.

`read/bloom.zig` probes the filters of open row groups during the scan, before other columns are decoded.

## Which literals are probed

Only literals the binder (`filter/parser.zig`) marks `stored`: values that are exactly a stored value of the column's
physical type, so their PLAIN bytes are what a writer hashed and what a dictionary holds. That covers INT32, INT64,
FLOAT, DOUBLE, BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY of the column's width, including DATE, TIME and TIMESTAMP literals
that land exactly on a stored tick and unsigned integers. It excludes DECIMAL (compared after decoding), INT96, FLOAT16,
BOOLEAN, NaN, repeated columns, encrypted chunks and chunks kept in another file. A float zero is probed as both signed
zeros, since `=` treats them as equal while their bits hash differently.

The hash is XXH64 with seed 0 over the PLAIN bytes, BYTE_ARRAY without its length prefix. The upper 32 bits pick a block
(fastrange); the lower 32 bits give one bit per word of it. That mask depends on the literal alone, so it is computed
once per literal: each row group then costs a multiply, a 32-byte load and an 8-lane vector AND/compare.

A filter whose header names another algorithm, hash or compression, or a size that is not a whole number of blocks,
reads as "no filter", never as an error.

## Reading them

A filter is asked before anything else of its row group is read, for local files and in S3 or Azure alike:

- **For which conditions.** `=` and `IN` with values that are known before the scan, on a column that has filters. Not
  for `IS NULL`, BOOLEAN, DECIMAL, FLOAT16 and INT96 columns, a comparison with NaN, or the keys of a join. If the
  conditions name more than 8,192 values, no filter is read: with that many, hardly any row group would be ruled out.
- **For which row groups.** Only those about which statistics leave a doubt.
- **Whole filters or blocks.** If the footer says how long a filter is (`bloom_filter_length`), zpq can read just the
  32-byte blocks that the values select. It does so if that saves at least a quarter of the estimated time. Blocks count
  only once a header read from the same file had the expected shape.
- **Local files** are mapped. On Linux, all the pages that a probe needs are asked for at once, headers first and then
  blocks, so a file that isn't in memory costs two rounds of parallel reads and not one after another per filter.
- **Files in a store** are read with several requests at once, each at most 8 MiB. Filters that lie near each other share
  one. The plan assumes 25 ms for a request and 80 MB/s for what it brings.
- **Whole filters are kept** by a warm Lambda and by a libzpq context, for later queries over the same object. They
  belong to its strong ETag: once that changes, or for an object without one, they aren't used. Blocks aren't kept, so
  where whole filters would be, zpq reads those even if they take up to four times as long as the blocks.
- **When it isn't worth it.** For files in a store the filters of a few row groups are read first. If they rule out
  fewer than a quarter of those, zpq stops asking. A filter that doesn't fit the memory set aside for them isn't read,
  and its row group stays.

A filter that is damaged, or of a kind zpq doesn't know, is no filter. A request that fails is an error.

A dictionary can rule out a row group too: if every data page of the filter's column is coded by it and none of its
values passes, no other column of that row group is decoded.

`--scan-all` reads neither, and doesn't use a filter that was kept. The query summary's `membership` object has the row
groups that each of them ruled out, `bloom_pruned` and `dict_pruned`.

## Writing them

By default, every newly encoded, fully dictionary-encoded output chunk gets a split-block filter at false-positive
probability 0.01, built from its dictionary entries rather than by hashing every row. A chunk that falls back to
non-dictionary pages gets no automatic filter. Whole-group copies preserve source filters. Page merging unions
complete compatible source filters, dropping incomplete or incompatible coverage. Neither copies nor codec changes
create a filter unless `--bloom-filter` asks for one; only explicit requests rebuild an incompatible filter.
Automatic filters are initially sized from the dictionary entry count.

`--no-bloom-filters` (JSON: `"bloom_filters_enabled": false`) disables automatic creation. Explicit
`--bloom-filter COL[:FPP]` specifications still apply, including to columns without dictionary encoding. The opt out
also applies to aggregate and limited Parquet output. BOOLEAN columns are not dictionary encoded.

`--bloom-filter COL[:FPP]` (Lambda: `bloom_filters`) asks for a filter on an output column, at false-positive
probability FPP (default 0.01). A filter is sized for every present value of the chunk being distinct, filled, then
halved for as long as its estimated false-positive probability, measured from the bits actually set, stays within FPP.
With a power-of-two block count, halving by OR-ing adjacent block pairs gives exactly the filter those values would
have filled at half the size, so the result is the size their distinct count calls for. Sizes are powers of two from 32
bytes to 128 MiB, which every reader accepts.

Filters are written together, one column's after another, with `bloom_filter_offset` and `bloom_filter_length` both
set. Other writers go row group by row group, so an equality on one column finds its filters scattered among the
others'; in a zpq-written file they are contiguous and a reader fetches them in one ranged read (split for
parallelism). Buffered filters flush once they reach `cuts.bytes / 8` (capped at `max_memory / 128` under an explicit
`--max-memory`): whenever that cap would be exceeded, the filters so far are written between two row groups, and an
equality takes one read for each place. Readers locate each filter through its own offset, so neither the order nor the place matters to them.
Memory, per requested column at 0.01: while a chunk is encoded its filter is first sized as if every present value
were distinct, about 1.2 bytes per present value rounded up to a power of two (so up to 2.4, and at most 128 MiB), and
folded once the chunk is filled. The folded filter takes 1.2 to 2.4 bytes per distinct value of the chunk. A copied
chunk's filter keeps its stored size, whatever probability it was written at. Everything here counts against
`--max-memory`, the filters that wait to be written too.

A byte copy keeps each copied chunk's filter, whatever probability it was written at; a requested column whose source
chunk has none is decoded to build one. A re-encoded row group gets automatic dictionary filters and any explicitly requested filters. Dropped columns
lose theirs. Explicit `--bloom-filter` requires `-o`, Parquet output, a non-aggregate query without a limit, and rejects
`BOOLEAN`, `INT96`, repeated (`LIST`/`MAP`), and `FIXED_LEN_BYTE_ARRAY` `DECIMAL` columns. The encoder also writes
`encoding_stats`, so its dictionary-encoded chunks can be pruned on their dictionaries by any reader.

## Checking it

- `bloom.zig` tests the probe against the spec's scalar `block_check` and `parquet-testing`'s `bloom_filter.xxhash.bin`,
  and that folding is exact.
- `membership.zig` pins the binder's `stored` decision to hand-computed PLAIN bytes for each type, fuzzes values of
  every type through the writer and back through the reader's keys, and covers the S3 planning choices against a
  simulated remote.
- `tools/check/cases/bloom.json` (zpq-check) checks against the spec's hashing alone that every value of pyarrow- and
  zpq-written chunks tests present, which chunks carry filters (automatic, opted out, explicit), that zpq's lookups
  match DuckDB's counts with filters and under `--scan-all`, and that filters prune.
