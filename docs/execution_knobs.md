# Execution overrides

These environment variables are for diagnosis and testing. They choose among execution paths that give the same
answer; they never change query semantics or bypass the checks on query shape, types and memory budget. Leave them
unset in ordinary use. The [hardware execution catalog](hardware-execution.md) lists every override.

Eligible fast paths are on by default. For the path switches (`ZPQ_INTEGER_RECORDS`, `ZPQ_BYTE_RECORDS`,
`ZPQ_MSD_RECORDS`), only the literal `0` turns a path off; zpq then uses its general executor.

`ZPQ_MSD_CACHE_ROWS` sets the scratch size, in records, of the retained-page COUNT top-k path. Unset, it is sized from
the smallest per-worker L2 cache over the process's CPUs (`hw.default_l2_bytes_per_worker` when the cache size cannot
be read: 1 MiB on x86_64 and aarch64, 256 KiB elsewhere): a 512 KiB budget gives 2048 records and 1 MiB gives 8192.
`0` selects a fixed 4096. A positive value is clamped to
16–16384 and rounded down to a power of two; a malformed value uses the default. The size chosen is reserved from the
memory budget and reported as `cache_rows` on the `msd_fold` profile event.

`ZPQ_DIRECT_HASH_FOLD` controls the adaptive direct hash-group fold over decoded batches (`direct_hash_fold` and
`direct_hash_fold_f64` in `--summary=json` `paths`), covering eligible numeric, single-string, two-key (including
nullable keys), expression, `HAVING`, DECIMAL, and mixed DOUBLE `GROUP BY` shapes. Unset or `auto` takes exactly the
queries whose plan without it is the generic hash route (`hash_group_by`, plain, partitioned or sketched), when the
ledger funds its live peak. Every other route keeps its query: `dense_fold`; `coded_group_by` (a key the footers show
dictionary-coded on any row group, with encoding stats or without, a join-published coded dictionary, or an integer the
footers bound to at most 4,096 values), unless the dictionary holds more than one entry in eight rows, which codes
nothing; `owner_groups`; the first-keys prefix of a bare `LIMIT`; a count cut with two or more aggregates beside the
count, with no filter, which computes them for the winning groups alone; and a filter that leaves fewer than one row in
eight, whose survivors the incumbent groups alone. The rule reads only the plan and the file
footers. The memory check after it prices the fold for the workers that will
run and the host's L2, so close to the memory limit the route can differ with `-j` or the machine, and the answer does
not. A DOUBLE or FLOAT sum or average is priced on one worker and a fixed cache size, so its route and digits are the
same at every `-j`. Where the query that reads a subquery takes its groups (`ZPQ_GROUP_PIPE`), the fold also takes
number keys that `coded_group_by` would keep, when the footers show that a run by codes would still hash at least
three rows in ten, a dictionary entry counting as 2/5 of one, unless a DOUBLE or FLOAT is summed. `0`/`off` disables the fold and keeps those routes; `1`/`force` forces eligible shapes onto the direct kernel. All grouped, scalar, and window `DOUBLE`/`FLOAT` `SUM` and `AVG`
routes use Neumaier compensated binary64 summation, carrying the compensation term through partial merges and
finalization. Grouped DOUBLE SUM and AVG are the same at every `-j`. Their last digits can differ with the memory
setting or the execution route, which add in different orders; where large values nearly cancel, more than the last
digits can differ. A `SUM` of only `-0.0` values returns `-0.0` consistently across zpq routes.

`ZPQ_GROUP_PIPE=0` turns off the folding of a subquery's groups straight into the aggregate that reads them
(`piped_groups` in `paths`): `SELECT count(*), max(c) FROM (SELECT k, count(*) AS c FROM t GROUP BY k)`. It applies
where the subquery or the last CTE runs on the direct fold and keeps all its groups, and the query over it has no GROUP
BY, join, ORDER BY over hidden terms, or aggregate whose value depends on the order of its rows (DOUBLE `SUM`, `AVG`,
`MIN` and `MAX`, `COUNT(DISTINCT)`). Anything that stops it, a memory limit included, runs the query as it does with the
pipe off.

The [packed byte-key SUM path](byte_topk.md) sizes its partitions and decode windows from the shared L2 and L3 caches;
its overrides are in the catalog too.

None of these settings changes group identity, output order, integer or DECIMAL results, or non-NaN float bits on
routes other than `DOUBLE`/`FLOAT` `SUM` and `AVG` (which can differ as noted above).
