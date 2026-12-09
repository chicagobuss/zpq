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

`ZPQ_DIRECT_HASH_FOLD` controls the adaptive direct hash-group fold over decoded batches (`direct_hash_fold` and
`direct_hash_fold_f64` in `--summary=json` `paths`). Unset or `auto` runs the planner's fixed selector, giving admitted
`dense_fold`, `coded_group_by`, `ordered_parts`, `owner_groups`, and join coded-dictionary paths priority and selecting
direct fold only in its prequalified region with funded ledger headroom; `0`/`off` disables it and keeps incumbent
routes; `1`/`force` forces eligible shapes onto the direct kernel. All grouped and scalar `DOUBLE`/`FLOAT` `SUM` and `AVG`
routes use Neumaier compensated binary64 summation, carrying the compensation term through partial merges and
finalization. Grouped DOUBLE SUM and AVG are deterministic across repeats and worker counts at a given memory setting
for a given execution route. Their last digits may differ across memory settings or execution routes. A `SUM` of only
`-0.0` values returns `-0.0` consistently across zpq routes. The selector judges how often a long PLAIN-encoded string
key repeats from a sample of the input's first rows, so keys that repeat only in cycles longer than that sample (say,
daily snapshots each sorted by key) can take the direct fold where the shared string table would have been faster.

The [packed byte-key SUM path](byte_topk.md) sizes its partitions and decode windows from the shared L2 and L3 caches;
its overrides are in the catalog too.

None of these settings changes group identity, output order, block-ordered summation, integer/DECIMAL results, or any
non-NaN float bits.
