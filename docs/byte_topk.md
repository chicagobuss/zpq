> Applies only to the 0.6 engine path retained for JSON `join` and legacy worker requests (`row_groups`, `plan`, and original aggregate worker operations); all other 0.7.0 queries run on `src/spine/`.

# Owned byte-key grouping: full answers and SUM/COUNT selection

One module, `src/core/owner_groups.zig`, groups short byte keys over owned records in complete owner partitions for
three shapes: an unfiltered `GROUP BY k` with COUNT(*) and one signed INT64 SUM (every group, first-appearance order),
and the same key with one signed INT64 SUM, or COUNT(*), under `ORDER BY` that aggregate and a bounded LIMIT. A key
of at most 16 decoded bytes is held inline for full answers, with its length beside the input ordinal and a NULL
flag. Top-H keys admit at most 15 bytes, reserving the last identity byte for length/NULL. Both layouts distinguish
empty, embedded-zero, variable-length and NULL keys. COUNT top-H owns no value lane: its record is the key,
ordinal and cached hash (24 bytes, in 512-byte blocks).
Decoded bytes establish every identity; metadata or an optional first-page sample may only decline the path.

Each owned record contains the packed identity, signed contribution, input ordinal, value-NULL bit and cached
hash. Private buffered blocks partition these records once. A worker folds a complete partition into reusable
key/i128-SUM/first-ordinal scratch, then retains its best H groups in a prepaid heap. H includes OFFSET. Every key
lives in one partition before selection, so the union of worker heaps contains the global top H. Negative sums
are valid; no incomplete group's partial sum is pruned. NULL ranks last in either direction and ties use minimum
input ordinal. The surviving rows reach the existing stable result sorter in first-appearance order.

No global per-input group array, winner array, bitmap, all-group merge or string ownership per group is needed.
Only final answer keys are converted back from integers and copied. JSON retains the ordinary i128 value
representation; Parquet applies the existing checked output conversion. The path admits relaxed GROUP BY order
because its deterministic answer also satisfies that option. Other aggregates, predicates, secondary order keys,
unsupported types, wider keys and larger cuts retain the established executor.
LIMIT 0 also declines this layout, including with a nonzero OFFSET. Outputs reconstructed from removed
dependent GROUP BY keys use the established executor; packed output reconstruction handles only bare keys.

A decoded key wider than the layout's limit (16 bytes for full answers, 15 for top-H) abandons the attempt and
replays the established executor from the beginning. A late long key can therefore waste nearly a full scan
before replay. Footer bounds and the bounded first-page sample can decline early, but never replace the check
on every decoded key.

The upfront ledger quote covers buffered records and worker tail fragmentation, bounded heaps, worker stacks,
all concurrent scratch high-water marks, and owned output descriptors/keys/names. Group scratch uses at most
40 bytes per input row; rounded u32 hash slots use fewer than another 16 bytes per row. Each worker's scratch
maximum belongs to a different complete partition, so the concurrent maxima sum to at most the input row count.
Allocation failure before consumption declines. A later decoder or scratch refusal releases the complete
attempt and uses the existing serial/mapped retry chain. Admission requires all inputs to be rescannable, and
no decoded view outlives its owner. Every record worker retains the query's complete projection and shared
canonical error-probe context.

Producer windows use the shared minimum per-worker L2 budget, counting views, integer/code/level lanes and
record work. The global forced decode-window option takes precedence. Partition sizing starts with the count
needed for worst-case group/slot scratch to fit L2, then bounds active producer buffers by
`hw.l3BytesPerActiveWorkerOrDefault(workers)`. Each partition needs one 16-record block and three u32 metadata entries
per producer; the L3 share also leaves room for the decode window and cache headroom. A smaller count may put
fold scratch in L3 instead of L2, but must still fit that L3 share. Unknown L3, ordinary unbounded decode windows
or incompatible phase budgets retain the L2-based count. Skew can exceed these cost estimates without changing
correctness. Cache choices never change key identity, exact sums, ties or output layout.
(Legacy override variables mentioned in older docs do not apply to `src/spine/`; see [execution_knobs.md](execution_knobs.md) and [hardware-execution.md](hardware-execution.md).)
Partition counts contribute to the reservation, so cache sizes can change admission near a memory-budget
boundary. Different hosts may choose the owned-record layout or the established executor for the same query
and budget; decoded values, row order and output bytes remain identical.

`src/core/owner_groups.zig` owns key identity, reservation, buffered partitions, the full answer's first-appearance
order and the complete-group heaps. The scan owns
shape admission and copying the final answer, and the ordinary consumer routes decoded batches through its
indirect record handle. Full answers and top-H share this module's codecs, scatter and group state.
