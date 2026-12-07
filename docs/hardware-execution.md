# Hardware-dependent execution

`core/hw.zig` discovers cache topology once per process. `hw.current()` and
`hw.forCpu(logical_cpu)` expose L1 data, L2 and L3 sizes and sharing CPU sets
for diagnostics. Execution policies use `hw.l2BytesPerWorker()`: the minimum
per-worker budget across the process affinity mask, captured once. This is
stable across scheduling and conservative on heterogeneous CPUs. Each cache
is divided by its sharing logical CPUs, reserving a share for an idle sibling.
Callers subtract fixed state and choose headroom for all live inputs,
temporaries, selection and group IDs.
`hw.l3BytesPerActiveWorker(workers)` divides the smallest whole L3 in the
same affinity snapshot by the query's active worker count. It assumes all
workers compete in that domain and conservatively ignores extra domains.
Unknown remains zero; this hint is also independent of the caller's CPU.

CPUID gives sizes and maximum sharing for the executing x86 CPU. Linux sysfs
supplies the other logical CPUs and concrete sharing sets, including separate
L3 domains. On aarch64 Linux, a sysfs without `coherency_line_size` (as in
some VMs) takes the line from `CTR_EL0.DminLine`. macOS has no affinity, so
every logical CPU is allowed and all get the record sysctl describes: on Apple
Silicon, the smallest per-worker share across performance levels
(`hw.perflevelN.l1dcachesize`, `l2cachesize` shared by `cpusperl2` cores), the
affinity minimum for a scheduler that may place a worker on any level; elsewhere, including Intel Macs,
`hw.l1dcachesize`/`l2cachesize`/`l3cachesize` shared as `hw.cacheconfig`
says, with `hw.cachelinesize` for the line. Missing data stays unknown (zero
bytes / an empty set); consumers must use a conservative path. Linux CPU IDs
beyond its fixed 1024-bit affinity mask are unknown. Discovery does not change
affinity and retains no open files. CPU hotplug or affinity changes after
discovery are outside this snapshot. An unknown allowed CPU makes the
execution budget zero, as does a Linux sysfs that lists caches without a
`size`; `hw.l2BytesPerWorkerOr(default)` lets each caller supply an explicit
fallback, and `hw.default_l2_bytes_per_worker` is a per-architecture one.

`hw.l1dBytesPerWorker()` uses the same affinity minimum and sharing rule.
`hw.cacheLineBytes()` returns the widest discovered L1 data-cache line in that
snapshot, with Zig's target cache-line estimate when unknown. Integer COUNT
owners reserve a worker-local exact preaggregation cache bounded by one
sixteenth of the L2 share and an L1-scale allowance (the larger of half the L1
share and one quarter of existing owner headroom). Unknown L1 uses one sixteenth of the L2 share. Capacity rounds
down to whole cache lines and then a power of two of 16-byte entries; less
than one line disables the cache. NULL uses the ordinary cache with a separate
identity bit. Evictions retain the exact count and minimum source ordinal,
so cache capacity changes work and memory only, including first-row ties.
The record reservation includes every worker's cache before scanning any rows;
ordered run owners omit it because they allocate no cache. COUNT owner fold
pointer tables start within the L2 share and grow from the exact groups seen,
without clearing a rows-sized table for a hot partition. The worst-case group
array remains reserved, with only discovered groups initialized.
Each input source tries two cache-line-widths of probes per slot. If fewer
than one record per slot was eliminated, the worker flushes exact partials
and bypasses the cache until the next source; later skew can still benefit.

Tests can set the thread-local `hw.test_cpu` fixture without affecting other
threads. Process-wide environment overrides are read at discovery; sizes
accept decimal bytes or uppercase `K` / `M` binary suffixes:

| Knob | Meaning |
| --- | --- |
| `ZPQ_HW_L1D_BYTES` | Replace discovered L1 data sizes, in bytes |
| `ZPQ_HW_L2_BYTES` | Replace discovered L2 sizes, in bytes |
| `ZPQ_HW_L3_BYTES` | Replace discovered L3 sizes, in bytes |
| `ZPQ_GROUP_KEY_FD` | Fault-free dependent integer GROUP BY keys; `0` groups by every key |
| `ZPQ_EXPR_BATCH_ROWS` | Force computed DOUBLE batches; `0` evaluates a whole row group at once |
| `ZPQ_DECODE_BATCH_ROWS` | Unset selects cache-sized decode for admitted float trees; `0`, invalid or overflowing values keep ordinary memory admission; positive values force the window path with a row cap |
| `ZPQ_LEVEL_RUNS` | Aggregate level runs: unset chooses run-dominated pages, `1` forces streaming, `0` always expands levels |
| `ZPQ_INTEGER_RECORDS` | Eligible integer inline aggregation; `0` selects the general executor |
| `ZPQ_SORTED_COUNT_STREAM` | Ordered COUNT top-K streaming; `0` retains the materialized run owner |
| `ZPQ_BYTE_RECORDS` | Eligible short-key inline aggregation; `0` selects the general executor |
| `ZPQ_BYTE_TOP_PARTITIONS` | Short-key SUM top-H partitions; unset costs L2 fold scratch and L3 producer buffers, `0` keeps 2048, positive values force a power of two in 64–16384 |
| `ZPQ_BYTE_TOP_BATCH_ROWS` | Short-key SUM top-H decode rows; unset uses shared cache headroom, `0` keeps ordinary decode admission, positive values force a power of two in 64–16384 |
| `ZPQ_MSD_RECORDS` | Eligible retained-page COUNT top-k; `0` selects the general executor |
| `ZPQ_MSD_CACHE_ROWS` | Retained-group scratch rows; unset uses shared L2, `0` keeps 4096, positive values force a bounded power of two |
| `ZPQ_PARTAGG` | `1` forces an eligible plain GROUP BY through shared tables |
| `ZPQ_DIRECT_HASH_FOLD` | Adaptive direct decoded-batch hash-group fold (`direct_hash_fold`, `direct_hash_fold_f64`): unset/`auto` runs the fixed incumbent-protecting selector with ledger headroom check; `0`/`off` keeps incumbent routes; `1`/`force` forces eligible fixed-width numeric shapes. Every grouped and scalar `DOUBLE`/`FLOAT` `SUM` and `AVG` route uses Neumaier compensated summation. Grouped DOUBLE SUM and AVG are deterministic across repeats and worker counts at a given memory setting for a given execution route. Their last digits may differ across memory settings or execution routes. A `SUM` of only `-0.0` values returns `-0.0` consistently across zpq routes |
| `ZPQ_KEYED_RECORDS` | `1` forces residual grouped queries not covered by `direct_hash_fold` (string keys, DECIMALs, multi-column float `SUM`/`AVG`, `HAVING`/offset) through the byte-record scatter and parallel typed partition fold (`keyed_fold` in `--summary=json` `paths`), redirecting covered fixed-width numeric shapes to `direct_hash_fold` and declining unsupported shapes or budget refusals back to the established executor |
| `ZPQ_NDV_UNION` | `0` turns off the planner's dictionary-union probe |
| `ZPQ_JOIN_BLOOM` | A hashed join build's Bloom filter: unset has probes read it where the table outgrows a worker's L2; `1` reads it always, `0` never. The filter is built either way, so the structure, the memory held, refusals and answers do not change |
| `ZPQ_EXPR_REGISTERS` | `1` forces the register evaluator (`src/core/expr/regs.zig`) on numeric aggregate arguments; every argument it declines stays on the tree evaluator. Read where a query's program is built, so only aggregate routes with a ledger take it |
| `ZPQ_EXPR_PROGRAM_PLANS` | `0` makes `FloatPlan`, `ExactPlan` and the exact tiles flatten each bound tree, as a tree with no program does, instead of planning from the query's program. Read where the program is built |

A positive `ZPQ_DECODE_BATCH_ROWS` caps windows at that many rows, rounded down
to a multiple of 64 with a minimum of 64. Ledger admission and its measured
64-row pilot may select a smaller window. The pilot resizes only between
windows, after the current window has been consumed; live vectors never resize.
The knob is parsed once from the query context as an unsigned
decimal integer. `ZPQ_EXPR_BATCH_ROWS=0` also disables automatic cache decode.

Sharing sets remain real under size overrides. Zero means unknown, letting a
caller test its conservative fallback. Invalid values leave discovery intact.
Execution-specific `ZPQ_*` forced knobs belong in this table as they land;
zero selects the general executor. Cache choices may change evaluation batches
or partition counts, never result bytes, checked-error precedence, row-group
boundaries, page sizes, float summation blocks or merge order. A cache size
must never reach any choice that changes bytes or float bits.
Retained-group admission, scratch headroom and override bounds are described in
[aggregation execution overrides](execution_knobs.md).

`ZPQ_EXPR_REGISTERS=1` evaluates the arguments it admits (`+ - * / % //` and DOUBLE negation over INT32, INT64, BOOLEAN,
FLOAT and DOUBLE flat columns and literals) in windows of `ZPQ_EXPR_BATCH_ROWS` rows, or the cache's share, in a few
registers shared by liveness. It declines a DECIMAL, a string, a function or CASE, and a nested, dictionary-coded or unsigned
64-bit column, and the tree answers those. The route is named `register_args` in `--summary=json`.

What is held, by differential tests and by cases whose first point forces the route: an argument runs its operands in the
order the tree does for that argument (first visit, left before right), whatever nodes another aggregate's argument
shares with it, with the tree's own kernels, so it answers what the tree answers and fails with the tree's error. A
fault in any window discards every window's results and replays the batch as one window, because a window may meet a
later operator's fault before an earlier operator faults in another window. A fault is raised only for a row the
argument consumes, never for a NULL operand's placeholder or a row a filter dropped.

Not held: that a query under a tight `--max-memory` succeeds or fails as the tree does. The windows' and the replay's
registers are drawn from the query's ledger, and a replay draws registers for the whole batch, which a window does not.
Equal budget behaviour, shown on the worker and not only on an allocator, is a gate before the route is chosen
automatically.

### Plans read from the program

`FloatPlan` (a computed DOUBLE argument), `ExactPlan` (a computed DECIMAL argument) and the exact tiles
(`src/core/expr/exact_tiles.zig`) share common subtrees across a query's aggregates. An argument tied to the query's
program (`src/core/expr/program.zig`) is planned from it; one with no program (a Lambda query, a bind with no ledger)
or built under `ZPQ_EXPR_PROGRAM_PLANS=0` is flattened from its tree, which is the reference. Both make the same nodes
in the same order, so a plan's size estimates, window and tile sizes, kernels and results do not depend on the source.
The routes are named `float_plan_program`, `exact_plan_program` and `exact_tiles_program` in `--summary=json`.

A root is read in the order its tree evaluates it (`Program.Walk`: first visit, left before right), never in the
program array's order, which is only topological: a node that another aggregate registered first sits below nodes this
root evaluates before it, and which of two failing nodes is reported follows evaluation order. The exact plan
evaluates a program node with a loop that takes the steps of the tree's recursion in its order, an operand's subtree,
then its rescale, then the other operand, so a rescale that fails is reported before the other operand's subtree is read.
A bare column argument and a tree reading the same column share one node whichever came first.

Held by differential tests that bind each tree twice, tied and untied, over random multi-root trees with NULLs and
selections; by pins whose faults sit where the array's order and the tree's differ; by cases whose first point forces
each route and whose later points run the reference and tight budgets; and by the parity gate, which counts each plan as
answered by the program or by the tree.

Not held: the exact tiles' admission (`exact_tiles.admits`) is a property the program derives for each node and the
check compares with the tree's own walk, but the plan-time size estimates in `consumer/scan.zig`
(`cacheExpandedTreeBytes`, `wholeFloatTreeBytes`) still walk trees.

`tools/check/cases/hardware.json` runs q1-like scalar and grouped float
answers through the CLI and requires the bytes of the 1M-L2, 32M-L3, j1 answer
under 256K, 1M and 4M L2 overrides, 256K/32M L3 overrides, j1/3/8/16 and
auto/0/64/256 decode windows.

Flat level streams are validated eagerly before the value decoder is installed.
The default retains encoded streams when runs of at least 64 levels cover half
the requested page rows, determined solely by encoded headers. Other mixed
pages keep the expanded path to avoid decoding packed values twice. This is a
performance hint; both paths perform the same validation.
`ZPQ_LEVEL_RUNS` recognizes exactly `0` and `1`. Empty strings, `00`, `2`,
signed numbers and whitespace select automatic admission. `--fast-levels`
still permits its existing single-run all-present proof under `0`.
RLE spans contribute weighted counts directly to histogram consumers. Other
consumers expand only their requested row window, without a page-sized level
array. Nested levels keep their established expanded representation.
The `path-parity` verify stage forces both `ZPQ_LEVEL_RUNS` variants over the
referee corpus and requires identical JSON and Parquet bytes.

Expression DAGs count every live input, widened lane, intermediate, null layout,
selection and group ID. Their row budget uses three quarters of each SMT
sibling's L2 share after fixed scratch. Batches align to 64 rows; a positive
forced size rounds down to that alignment, with a minimum of 64. The knob
bypasses cache admission for cross-host experiments. The engine reads it once
from the query context and passes a value to workers; evaluating a row group
does not consult the process environment. Checked integer/DECIMAL
trees retain the general evaluator's error precedence. Grouped DOUBLE folds
carry each group's running sum in row order across batches; scalar sums keep
their canonical 64-row reduction and row-group merge boundaries.

The x86 decoding follows the deterministic cache leaves (4 / 0x8000001d), as
documented by the [Linux cache discovery implementation](https://github.com/torvalds/linux/blob/master/arch/x86/kernel/cpu/cacheinfo.c).

Automatic decode admission requires a computed fault-free FLOAT/DOUBLE tree.
Scalar calls share one expression DAG per decoded window and feed prepared
values to the established typed folds. Grouped calls use the existing coded
fold; partition and owned-record consumers keep their own admission. Checked
integer/DECIMAL expressions and unsigned 64-bit aggregate inputs keep their
established path. The forced decode knob exercises eligible windows even when
cache discovery is unavailable.

The cache quote includes decoded values and levels, every live DAG result,
bare-column widening, filter/null masks, key codes, composite scratch and
aggregate state. It also covers the expanded tree if a window of NULL keys
declines recoding. Byte columns require an encoded-header proof that a single
dictionary precedes only dictionary-encoded data pages. Its payload size bounds
one copied string even if every row repeats the longest entry; dictionary
entry counts bound key-domain products. These facts come from page bytes,
not statistics. Unbounded/plain byte columns, excessive composite state or
unknown cache sizes decline automatic admission. A failed admission allocation
also falls back to ordinary execution. Header facts are memoized once per
column chunk per query and shared across workers and passes. The memo uses one
hash shard per active scan worker, initialized before scanning, so independent
header walks proceed in parallel. A refused shard allocation retains a single
inline memo. The shards retain only
sizes/counts, never pointers into input windows. Refusal to allocate the
optional memo leaves that hint uncached. Optional planning and decode attempts
have separate refusal flags, reset per attempt, so a declined hint cannot
misclassify a later host allocation failure.

The row cap is a multiple of 64 within three quarters of the stable per-worker
L2 share after fixed scratch. Memory admission can shrink it further. Decoded
row vectors stay local to that window; full decompression-page buffers retain
their separate bounded lifetime and can still produce DRAM traffic. Cache
windows never alter the canonical scalar reduction blocks, grouped row order,
row-group merges, or output layout.

Automatic decode also compares the whole-row-group hot-state estimate with
that stable L3 share. It counts encoded codes/presence, plain values/levels,
one decompression buffer and aggregate scratch. If that estimate fits, the
whole-row-group path avoids batching overhead at low concurrency. This L3
comparison is a cost hint; the admitted window's L2 quote remains conservative.
An unknown L3 leaves the L2 policy in place. A positive forced decode size
bypasses the L3 cost choice. Both paths keep identical float blocks and bytes.
