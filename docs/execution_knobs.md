# Execution overrides

These environment variables are for diagnosis and testing. They choose among execution paths that give the same
answer; they never change query semantics or bypass the checks on query shape, types and memory budget. Leave them
unset in ordinary use. The [hardware execution catalog](hardware-execution.md) lists every override.

Eligible fast paths are on by default. For the path switches (`ZPQ_INTEGER_RECORDS`, `ZPQ_BYTE_RECORDS`,
`ZPQ_MSD_RECORDS`), only the literal `0` turns a path off; zpq then uses its general executor.

`ZPQ_MSD_CACHE_ROWS` sets the scratch size, in records, of the retained-page COUNT top-k path. Unset, it is sized from
the smallest per-worker L2 cache over the process's CPUs (640 KiB when the cache size cannot be read): a 512 KiB
budget gives 2048 records and 640 KiB gives 4096. `0` selects a fixed 4096. A positive value is clamped to
16–16384 and rounded down to a power of two; a malformed value uses the default. The size chosen is reserved from the
memory budget and reported as `cache_rows` on the `msd_fold` profile event.

`ZPQ_KEYED_RECORDS=1` forces admitted grouped queries through the real workers into memory-funded, owned records
(a key of any length, one slot per aggregate argument, a 64-bit source position, tagged with the ordered block that
produced them) and folds each partition in parallel into typed state rows with per-partition key arenas and
block-ordered DOUBLE partials (`keyed_fold` in `--summary=json` `paths`). Shapes it does not admit (computed or
non-numeric keys/arguments, FILTER, DISTINCT, string or extended aggregates, streamed inputs) decline and fall back
to the established executor. Preserves group identity, output order, block-ordered floating-point summation, and
exact bits for finite values, signed zero, infinities, `min`/`max` (including NaN payload), integers, DECIMALs, and
NULL validity; for FLOAT/DOUBLE `sum` and `avg`, two NaNs match regardless of sign or payload. A `--profile` trace
carries a `keyed_scatter` and a `keyed_fold` event when it ran.

The [packed byte-key SUM path](byte_topk.md) sizes its partitions and decode windows from the shared L2 and L3 caches;
its overrides are in the catalog too.

None of these settings changes group identity, output order, block-ordered summation, integer/DECIMAL results, or any
non-NaN float bits; under `ZPQ_KEYED_RECORDS=1`, two NaNs in FLOAT/DOUBLE `sum` or `avg` match regardless of sign or
payload.
