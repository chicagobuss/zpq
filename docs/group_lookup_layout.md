> Applies only to the 0.6 engine path retained for JSON `join` and legacy worker requests (`row_groups`, `plan`, and original aggregate worker operations); all other 0.7.0 queries run on `src/spine/`.

# Group lookup layout

Fixed-width normalized keys use eight-byte slots: a projected 32-bit hash and a 32-bit group id. The hash only
rejects candidates. A match always compares the complete normalized key, including its null markers. Group ids
index separate key, first-position and aggregate buffers. The full 64-bit hash remains the routing value for
partition, census and certified top-k decisions.

A probe returns either the existing id or the first empty slot. Insertions reuse that slot unless capacity growth
changes the mask. Rehashing uses the cached projected hash. The load factor stays below three quarters, so a
probe always finds an empty slot. Variable-width keys use an adapted map insertion carrying the already-computed
hash; only growth needs a preliminary lookup. A new slot temporarily borrows its key and is removed on failure.
The owned key and id are published after all buffers have capacity.

Fixed keys are packed and hashed in batches of 64 rows before lookup. Larger tables prefetch the initial slot.
Consumption remains in input row order, preserving first appearance, canonical float-key normalization, error
propagation and aggregate reduction order. Variable-width keys retain the existing resolver and string memo.

A useful local reduction can clear its fixed table while retaining allocated buffers. The retained capacity
remains charged to the shared budget; no group ids or owned aggregate values survive the clear. Abandoned and
final flushes release the buffers, including final flushes whose table is already empty. Variable-key tables
continue to release their owned keys on reset.

COUNT top-K uses one certificate with hot counters, cell bounds and hash-class bounds as state choices. An input-wide
sample chooses integer hot membership; a complete pass counts those lanes exactly and counts every cold row into
its bound. Late, NULL and out-of-range values remain cold. Saturated bounds cannot certify an exclusion.

When cells do not separate the cut, owner partitions collect four-byte hash fragments in 512-byte frontiers. The
partition supplies eight additional identity bits. A collision only raises a bound: the residual groups complete
keys and certifies only when its exact cutoff exceeds every excluded bound. The COUNT singleton case may instead
prove that enough complete singleton groups first appear before every excluded tie. Cell and identity candidates
share the residual scan and verification; discarded count records are released before that scan. Legacy
`ZPQ_SKETCH_*`/census controls select producers within this certificate, rather than separate COUNT executors.

For unfiltered short byte keys, COUNT-ranked payload cuts can collect identity bounds during the first key pass,
then fold payload state only for admitted full keys. COUNT alone proves the cut, so signed integer SUM is valid;
integer AVG keeps its exact sum and non-NULL denominator. MIN/MAX and first positions retain their ordinary
semantics. Fallible payload expressions, DECIMAL overflow and order-sensitive float folds keep their established
eligibility exclusions. Payload columns still decode through the normal paths, including losing-group rows;
a small candidate row count does not imply sparse payload pages or suppress their required decode errors.

A grouped LIMIT without ORDER BY discovers the H least first positions, where H includes OFFSET. Each worker
retains at most H exact keys and lowers a shared discovery ordinal when its own Hth key appears. Later ranges
can then stop discovery. The existing slice decoder bounds its read windows even without an explicit decode
budget. Reconciliation compares complete keys and minimum selected ordinals; the complete-input pass then counts
those keys exactly once. Discovery never supplies partial counts as the answer. HAVING, fallible key expressions,
order-sensitive folds, gated sources and fallible aggregate calls retain the ordinary route.

COUNT DISTINCT uses the same hash-class membership, residual scan and strict cutoff proof (`census_distinct`). A class's row count
bounds every full key's distinct score, including NULL arguments that do not add to that score. If the first
candidate set cannot prove the cut, one bounded widening pass admits only new classes and retains completed
exact groups. A failed certificate releases its trial state and hands off to the pair owner (`census_distinct_handoff`)
or replays the ordinary exact route; budget pressure
in the trial is a reason to decline. The class maps share one filter, with map lookup deciding exact membership.

A readable, cache-sized integer footer range can choose the secondary hot interval without sampling that column.
It is a membership hint: complete counts still route NULL and out-of-range values cold, so even misleading bounds
cannot exclude a winner. Absent, unreadable or wide bounds retain value sampling to tolerate rare outliers.
Input-wide sample windows run on row-group tasks in the existing worker pool, with private sample maps and
decode scratch. Their merged counts cover the same global row budget, including windows crossing row groups.

Integer full, SUM top-H and COUNT top-H answers may fill the same owner state from decoded nondecreasing runs. Footer bounds only select
the attempt. Each source verifies every decoded key; NULL or any descent declines and releases the state before
the ordinary owner-record replay. Partial sums stay i128 through seam folding, including a chain spanning more
than two sources. Only complete sums are narrowed. Run groups use the existing source-ordinal winner map and
window writer, preserving first-appearance order and output row-group boundaries. The ordinary owner reservation
covers their group, winner and ordering arrays; no separate grouped executor or tuning option is introduced.

After all source seams are reconciled, SUM/COUNT top-H selects complete run groups with the existing per-worker heaps
and first-ordinal tie rule. Ordinary owner folding also compares each record with the previous complete inline
key before probing; exact lengths and NULL flags still participate in identity. This shortcut preserves every
row update, including i128 sums and minimum first ordinals. NULL records take the ordinary probe.

COUNT top-H admits the value-less integer run producer only when the footer order hint selects it. Every decoded key
and seam must still verify; a refusal returns to the existing general COUNT plan. It decodes no SUM value column.

Run fragments are contiguous within each source's disjoint row reservation. Their first ordinals still index the
winner map, which resolves to compact fragment ids. Seam removal and top-H selection consult that map through a
group's ordinal; output windows already resolve the same indirection. The reservation and row limit are unchanged.
