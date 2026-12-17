# Changelog

## Unreleased

- **An unaliased window item is named as DuckDB names the expression** (`(v + 1)`, `sum(v) OVER (ORDER BY v)`). The query used to be refused for want of an alias. A window whose text is not that name still asks for one.

- **`ORDER BY c0` after a set operation is an unknown column**, as it is in DuckDB. The scratch columns were named `c0`, `c1`, so that `ORDER BY` sorted by the first column. They now use names a query does not write. `ORDER BY` an output name or a position is unchanged.

- **A window query with a column alias such as `c1` or `w0` no longer sorts by that column when ORDER BY names a column the query does not select.** zpq's internal columns in a window query carried those names.

- `zpq query --format arrow` streams query results as Arrow IPC to stdout or a local output file.

- **`--summary=json` names the fast paths a query's scan took**, in a new `paths` list (`coded_group_by`, `entry_keys`, `owner_groups`, `ordered_parts` and the others in docs/output-format.md), and `--explain` lists the ones its plan commits to before it reads a row group. The names are stable, so a script or a test can tell which path answered. Answers and timings are unchanged.

**Faster:**

- **An aggregate of an expression over one dictionary-coded column, such as `sum(price * 2 + 1)` or `max(lower(name))`, now evaluates the expression once per dictionary entry instead of once per row,** in queries without GROUP BY. Answers, DOUBLE digits and error messages are unchanged, and `--summary=json` names the path `entry_args`. `sum(a + b)` and `sum(a - b)` of two dictionary-coded integer columns without NULLs sum the columns apart (`split_sum`) when the columns' ranges show that no row can overflow.

- **A CASE over one dictionary-coded column, as a GROUP BY key or inside an aggregate, is now evaluated once per dictionary entry too,** as in `GROUP BY CASE WHEN width < 800 THEN 'small' ELSE 'big' END` or `sum(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)`. Answers and error messages are unchanged.

- **High-cardinality and skewed fixed-width numeric `GROUP BY` queries now fold decoded batches directly through an adaptive ledger-funded hash-group kernel (`direct_hash_fold`, `direct_hash_fold_f64`),** bypassing intermediate byte records. The fold takes a query exactly when the plan without it is the generic hash route; `dense_fold`, `coded_group_by` (a key the footers show dictionary-coded, a join-published coded dictionary, or an integer the footers bound to at most 4,096 values), `owner_groups`, a bare `LIMIT`'s first-keys prefix, an unfiltered count cut with two or more aggregates beside the count, and a filter that leaves fewer than one row in eight keep theirs; a dictionary with more than one entry for every eight rows codes nothing, so its query is the fold's. The rule reads only the plan and the file footers. A live-peak memory headroom check after it, with clean rollback and same-budget parity, leaves the query to the incumbent when the ledger cannot fund the fold; it prices the fold for the workers that will run and the host's L2, so close to the memory limit the route can differ with `-j` or the machine, and the answer does not. A DOUBLE or FLOAT sum or average is priced on one worker and a fixed cache size, so its route and digits are the same at every `-j`. `ZPQ_DIRECT_HASH_FOLD=0` keeps every query on the other routes and `ZPQ_DIRECT_HASH_FOLD=1` forces eligible shapes onto the direct kernel.

- **An aggregate over a grouped subquery or CTE folds the groups as they finish,** as in `SELECT count(*), max(c) FROM (SELECT k, count(*) AS c FROM t GROUP BY k)`. The inner answer was built, sorted and kept whole before the outer query read it; now each worker hands its finished groups over, so the query takes less time and memory and may answer within a `--max-memory` that refused it. It covers an outer query without GROUP BY, with or without a WHERE, over number, date and DECIMAL keys, and over string keys without a dictionary; `--summary=json` marks it `piped_groups`. Answers and error messages are unchanged, and `ZPQ_GROUP_PIPE=0` turns it off.

- **A plain-row `ORDER BY` now sorts on several workers when it keeps more than 65,536 rows (OFFSET included), or has no LIMIT, over an input of at least 10,000 rows,** where one thread kept the rows in a heap or sorted them all. It runs on at least two workers that the query's `--max-memory` funds, with at least two row groups to share, and answers, row order and error messages are unchanged. When footer statistics let the serial heap skip more than half the rows, the rows it would read must be at least twice the keep. A keep through 65,536 still takes the parallel gather it always took. `ZPQ_ROWS_RUN=0` keeps every query on the previous route (`--summary=json` names the new one `row_run`).

- **Some sorts and top-N queries that were refused for memory may now answer within the same `--max-memory`.** A plain-row `ORDER BY`, with no LIMIT or with a LIMIT the serial heap cannot hold, that stopped with `ExceededMemoryBudget` is tried once on the worker-run route at the identical budget, and `--summary=json` marks an answer `row_run_recovered`. A sort the previous route answered is not retried and runs as before, and one that still does not fit is refused as before. Whether a given budget now answers depends on the input and the number of workers; nothing beyond that is promised.

- **An `ORDER BY ... LIMIT` over computed sort keys or outputs now ranks on several workers,** as one over plain columns already did, when no row of its keys, its outputs or its WHERE can raise an error: `ORDER BY lower(s)`, `ORDER BY length(s) NULLS FIRST, s`, `SELECT s AS name ... ORDER BY name`. A key or output that can fail on some row (a cast from text, integer arithmetic zpq cannot prove stays in range) keeps the serial heap. Answers, row order and error messages are unchanged.

- **Opening many S3 files no longer reads 1 MiB per footer, and a scan over many S3 files overlaps its fetch batches.** Answers and error messages are unchanged.

- **`zpq fanout` over a glob, a join of S3 tables and `--explain` read the footers of many files sooner.** They read 8 at a time, where a plain query over the same files reads 64. Now they read up to 64 too, or fewer when `--max-memory` holds fewer, and a fan-out reads each footer in one request instead of two unless it is longer than 64 KiB. When S3 answers SlowDown until a footer read runs out of attempts, it is tried again with at most 8 at a time before the query fails. A plain query over many S3 files now does this too.

- **`zpq fanout` chooses its own number of workers, and shares a glob's work by bytes.** Without `--workers` it used 32. It now uses one for each 128 MiB the query reads, up to `--concurrency` (128) or 32, whichever is more, and fewer than 32 only when each would read under 16 MiB. `--concurrency` still limits how many run at once. A glob's files are shared out by the bytes of the columns the query reads, where each row group counted the same before. Named files have no sizes without reading their footers, so their row groups (`--counts`) or their number stand in. A width the caller gives is used as it is, and answers are unchanged.

- **`zpq fanout` no longer fails because its own workers hold every free Lambda slot.** A call that Lambda refused for want of concurrency (HTTP 429) was given up after three attempts, a few seconds, while the query's other calls were still running. It now waits for one of them to end and is sent again. When none is running, three refusals in a row still fail the query with Lambda's error.

- **Opening many TLS connections at once rarely stalls the static Linux builds now.** With more connecting threads than CPUs, a `zpq fanout` coordinator could spend a second or two spinning on a lock in the C library's allocator and send nothing. TLS memory now comes from mimalloc, as zpq's own does, for about 0.11 MB more peak memory per open connection.

**Changed:**

- **Neumaier-compensated `DOUBLE` and `FLOAT` `SUM` and `AVG` across every grouped, scalar, and window execution route (fixes inherited catastrophic-cancellation loss and enables `SUM`/`AVG` of `DOUBLE`/`FLOAT` over windows).** Previously, default/incumbent grouped routes and scalar paths summed `DOUBLE`/`FLOAT` left-to-right without compensation, losing small terms around large cancelling values (for example returning `2.5` / `0.625` instead of exact `3.5` / `0.875` on the sealed `dbl_edge_cases.parquet` cancellation groups and `1012` / `0.98828125` instead of exact `896` / `0.875` on the committed `g2dbl` `k = 7` group), and window `SUM`/`AVG` over `DOUBLE`/`FLOAT` refused with `WindowFloatAggregate`. Every grouped execution path (`coded_group_by`, `ordered_parts` / one-table merges, `hash_group_by`, `dense_fold`, `owner_groups`, residual `keyed_fold`, `direct_hash_fold_f64`, grouped joins, CSV, and CTE stages), every scalar path (plain, coded, SIMD 64-row blocks, and sliced), and every supported window/frame family (whole-partition, prefix, suffix, and bounded sliding `ROWS`/`RANGE` frames via a zero-subtraction Neumaier two-stack queue, returning nullable `DOUBLE`) now uses Neumaier compensated binary64 summation (`F64Sum`), carrying the compensation term through partial merges and finalization while preserving `NULL`s, empty groups/frames, `±Infinity`, and deterministic quiet first-`NaN` propagation (including clean `NaN`/`±Infinity` exit on sliding frames). Grouped and window DOUBLE SUM and AVG are the same at every `-j`. Their last digits can differ with the memory setting or the execution route, which add in different orders; where large values nearly cancel, more than the last digits can differ. A `SUM` of only `-0.0` values returns `-0.0` consistently across zpq routes (and `AVG` of only `-0.0` likewise returns `-0.0`). Measured on the sealed cancellation fixture (`dbl_edge_cases.parquet`, ten groups of `[1e16, 1.0, -1e16, 2.5]`, exact `Decimal(50)`/`fsum` `SUM = 3.5` / `AVG = 0.875`): zpq answers `3.5` / `0.875` on every grouped, scalar, and window route; DuckDB `2.0.1` (`8d78114e90`) ordinary `SUM`/`AVG` answers `2.5` / `0.625` at `threads=1` (grouped, scalar, and window) and varies across runs when multi-threaded; Polars `2.2.0` lazy Parquet execution (Granite receipt) returns varying inexact answers across the ten groups at both 1 and 16 threads (scalar `2.5` / `0.625` at 1 thread, `4` / `1` at 16 threads), and Polars `1.43.2` grouped returns `2.5` / `0.625`.

- **Native benchmark judging for floating-point `SUM` and `AVG` pins (0.7.0 compensated summation; pins re-derived):** The floating-point PDS-H Q1/Q6, `bench100` B1–B5, and floating neighbour benchmark pins are derived from independent exact rational references, and the native benchmark judge now tests every measured engine independently against those exact references within `|observed − exact| ≤ 4 ULP` at declared `FLOAT`/`DOUBLE` precision for aggregate `SUM`/`AVG` columns (preserving exact non-aggregate floats, keys, non-floats, schemas, row counts, and ordering, with near-tie substitution permitted only between directly ≤4-ULP peers at a top-N cutoff, without imposing any ULP ceiling on user-facing grouped or window `DOUBLE` drift).

- **A query's expressions may nest as deep as DuckDB allows (1000 levels), and `--max-expression-depth N` raises it.** At the parser ceiling, 994 operators in a `SELECT`, `GROUP BY` or `ORDER BY` chain—and 993 in a `WHERE`, `QUALIFY` or `HAVING` comparison, or 992 in a join `ON a.id = b.id AND b.id < chain`—are refused as `QueryTooDeep` (exit 2), matching DuckDB 2.0's default `max_expression_depth = 1000`. A constant chain on the value side of a `WHERE` or join `ON` comparison (`WHERE id < 1 + 1 + ...`) is folded to a literal, so at the default limit 992 operators answer in `WHERE` (991 in `ON`), and a query that answered in 0.6 with a longer chain, such as a `WHERE id < 1 + 1 + ...` of 20,000 terms, now needs `--max-expression-depth 20007` (the refusal names the depth to pass). The message gives the query's depth (`the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; --max-expression-depth raises it`). A run of one AND or of one OR counts as one level, as DuckDB's flattened conjunctions do, so a WHERE of 50,000 `OR` terms is no deeper than three. N raises only those folded constant chains in `WHERE` and join `ON`: the parser's own stack and nesting counters (parentheses, calls, CASE, subqueries, CTEs, derived tables, parenthesized set operations) stay capped at 1,000 (`QueryTooDeep`) so a larger N cannot overflow the stack where DuckDB's setting can; every other computed expression (in `SELECT`, `GROUP BY`, `ORDER BY`, `QUALIFY`, or non-constant expressions) stays capped at 32 levels in the binder (`ExpressionTooDeep`, exit 2), `--filter` and `HAVING` grouping cap at 32 levels (`FilterTooDeep`; SQL `WHERE` grouping counts against the binder's 3-per-group predicate-node budget, up to 96 bound nodes), post-aggregate arithmetic caps at 32 levels (`PostAggregateTooDeep`, exit 2), and unaliased column names, grouping sets, and join tables cap at 64. libzpq takes the override as the `max_expression_depth` option of `zpq_open` (a whole number from 1; the service ignores a request field of that name), and the service and the Lambda read the operator's `ZPQ_MAX_EXPRESSION_DEPTH`; the WASM build keeps the default. A long chain's tree is drawn from the query's memory budget as it is parsed: past `--max-memory` it is refused with the memory diagnostic, before the tree is built. Results past DuckDB's default are checked against DuckDB with its limit and stack raised, PostgreSQL 16 and exact arithmetic.

- **A long chain in a query no longer costs stack.** `WHERE id < 1 + 1 + ...` with thousands of terms was refused as `ConstantTooDeep` when the thread's stack could not hold a frame per term; the fold now keeps its work in memory, so such a query answers wherever it fits the expression depth limit (previous entry), and `ConstantTooDeep` is gone. The same holds for the chains of a join's FROM and ON lists, `GROUP BY ALL`, and a window query's select list and QUALIFY, which now reach the last stage as one chain (`a OR b OR ...`) instead of a pair of parentheses a term. A WHERE of more than 62 conjuncts also finds its `IN (SELECT ...)`: the join binder looked at the first 62 only.

- **`avg()` of a DECIMAL is one DECIMAL everywhere.** `avg(x)` over DECIMAL(p, s) answers DECIMAL(q, s + q - p) with q = min(38, p + 4), the exact sum over the count rounded once, half away from zero, and every consumer reads that value: a bare column, an expression (`round(avg(x), 2)`, `avg(x) * 3`), HAVING, ORDER BY, the LIMIT cut, a window's keys and its argument, QUALIFY, a join key, a CTE, a `-o` file, a window `avg()` over a DECIMAL and an S3 fan-out. 0.6 answered a bare column as that DECIMAL but read an average inside an expression, a comparison or a window as a DOUBLE computed as DuckDB's plan does, so the same data could answer differently with a redundant FILTER, between a query and its CTE, or on arm64. A bare average's type and printed digits are unchanged, and so are `avg_state` (its exact sum and count, now ranked and compared by the same mean) and an AVG of integers or DOUBLEs, which stays DOUBLE.

  What changes, and what to do: means that round to the same DECIMAL are equal, so over DECIMAL(4, 0) the averages 1/200 and 1/201 are both 0.0050 and `HAVING avg(x) = 0.005` keeps both groups, where 0.6 compared the DOUBLEs and dropped one; ORDER BY ties break by the other keys. `round(avg(x), 2)` rounds the DECIMAL, so the average of 1.01 and 1.02 is exactly 1.015 and rounds to 1.02 (0.6 gave 1.01, as DuckDB 2.0 does, because the nearest DOUBLE lies below 1.015). An expression over an average follows DECIMAL's rules: `avg(x) * y` is a DECIMAL and overflows past 38 digits (the error now names the cast to ask for), `/` is still a DOUBLE, and an expression that mixed it with a DOUBLE converts it as any DECIMAL converts. At precision 38 the type is the input's own, so an `avg` over a `sum` has no extra digits (the mean of 0 and 1 is 1). To keep the old DOUBLE, average a DOUBLE: `avg(CAST(x AS DOUBLE))`; for another scale, `avg(CAST(x AS DECIMAL(p, s)))`. A window `avg()` over a DECIMAL column is a DECIMAL(q, s + q - p) where 0.6 answered a DOUBLE, and a frame whose sum passes 128 bits averages where 0.6 failed with `WindowSumOverflow`; `sum(avg(x))` and `avg(avg(x))` over a window now add DECIMALs where 0.6 refused them. Results written with `-o` by a query that used an average in an expression are DECIMAL columns where 0.6 wrote DOUBLE.

- **The fan-out plan has a second wire version, a flat list of nodes.** A `prepare_aggregate` or a worker query may carry `plan_version: 2`, which sends a plan's expressions and predicates as a list whose operands are indices of earlier nodes, so a plan nests five JSON containers however long its expressions are, where version 1 nests two to four a level and is refused past 304. Workers read both versions, and `capabilities` lists `structured_plan_versions: [1, 2]`. A coordinator asks each worker, sends the highest version they all list (version 1 to a fleet with a worker from before this release; a worker that lists no plan versions leaves the fleet with none, `UnsupportedPlanVersion`), and refuses a plan version 1 cannot carry as `PlanTooDeep` before any preparation is sent. Nothing has to be upgraded together: version 1 requests, plans and plan digests are unchanged, the partial protocol keeps its own version, and the expression depth limits have not moved. A version 2 plan is refused (`BadFieldType`, naming `plan`) if an operand is not an earlier node of the right kind or a node is used twice or not at all; version 2 is refused for an aligned join preparation, which has no plan. The format is in `tools/serverless/PLAN-V1.md`.

- **A plan that names a binary `neg` operator is refused (`BadOperator`).** `neg` is the binder's own form of unary negation. A plan or syntax tree that carried it as a binary operator answered the negation of its right operand for DOUBLE operands, was a type mismatch for integers, and for DECIMAL operands reached an unreachable branch; the binder now refuses it for every type, in either plan version.

- **A structured aggregate takes its query's memory budget at admission, and what it builds is drawn from that budget.** A request that carried only a plan skipped the embedding gate that a text aggregate takes, and the plan it decoded was held outside the budget the engine ran on. A plan, source snapshots, a partial's parsed fragments and an aligned partial's snapshots and key filter are now built only after the request is admitted, in an arena whose backing blocks (unused capacity included) count against `max_memory` (less the profiler's buffers) as it obtains them, and are freed before the admission is given back; the engine and a replicated join run on one share, the budget less what is then held, so a partial's explicit source snapshots are no longer taken out twice (`ExceededMemoryBudget` when the plan alone does not fit). A waiting or refused caller builds nothing. The request's own JSON is still parsed before there is a budget: Invoke bounds it at 6 MiB, libzpq by the length its caller passes.

- **A partial's plan digest is the one it always was for every join a request can carry.** A join nested past 256 containers, which the checked JSON writer cannot write, is hashed by a writer without that limit, over the same text the previous worker hashed (in a build that could write it); a plan too deep for any writer there is refused as `PlanTooDeep`.

- **The fan-out partial protocol is version 2.** A `partial_aggregate` answer now carries `avg_decimal`, the DECIMAL type of each AVG's input, so the coordinator finalizes a DECIMAL mean exactly where 0.6 divided floats. A coordinator reads only version 2: an answer of version 1 (a 0.6 worker), a mix of versions, or workers that report different input types for one AVG is refused (`UnsupportedPartialVersion`, `MergeMismatch`), never merged as if it carried the type. Upgrade workers and coordinators together. `prepare_aggregate` answers `avg_decimal` too, and a coordinator refuses a preparation without it.

- **Building from source needs Zig 0.17.1 or a later 0.17 release.** `build.zig` used to accept 0.17.0, though CI and releases build with 0.17.1. It now refuses older versions by name.
- **A query nested deeper than zpq reads is refused by name, as `QueryTooDeep` (exit 2).** A query nested past the SQL parser's 1000-entry stack was refused as `SqlParseError` ("parser stack overflow"); the refusal now names what was too deep and the parser's limit. A parse that would leave the thread too little stack is refused the same way, naming the stack it had. **Dependent CTEs, derived tables or parenthesized set operations nested past 1,000 levels now receive `QueryTooDeep`, as DuckDB refuses them, where 0.6.3 answered some of them:** a chain of 1,001 to a few thousand CTEs each reading the last answered there, until the stack ran out and zpq crashed. Nested `position(...)` and `TRY_CAST(...)` calls past 1,000 levels, and any of these nested past the stack the thread has, are refused the same way, naming what nested too deeply. A chain of 998 CTEs, the longest DuckDB takes, answers in a release build, and a `UNION` chain of any length runs its branches at one call depth. Every other query that answered before answers the same.

- **Two refusals name the limit they hit.** Arithmetic over aggregates nested past 32 levels was refused as "filter parentheses nest too deeply"; it is now `PostAggregateTooDeep` ("arithmetic over aggregates nests too deeply (limit 32)", exit 2). A join of more than 64 tables was refused as an unsupported join shape; it is now `JoinTooManyTables` ("a join reads at most 64 tables", exit 1). A CASE condition now counts toward the 32-level nesting limit of the expression around it, so a condition nested as deep as the limit allows fits only in a CASE at the top.

- **libzpq runs a request on the caller's thread on macOS and Windows too**, as on Linux, when the thread has at least 4 MiB of stack left. A thread with less, or a stack the host switched to (a fiber), hands the request to a thread of zpq's own, as before.

- **An `ORDER BY ... LIMIT` whose WHERE can fail on a row raises the error at every `-j`.** With a term such as `CAST(t AS BIGINT) >= 0`, a row the cast cannot read in a row group the ranking passed over by its statistics was never read at `-j1`, so the query answered, while at `-j16` the workers read that group and the query failed. Such a query now reads every row group, and fails at every `-j`, as DuckDB does.

- **A join may carry an `IN (SELECT ...)` whose list repeats a value.** Beside a table the query only filters by, such a list was refused as "join lookup keys are not unique"; it now answers, once for each matching row, as `IN` means. A table the query joins must still hold each key once.

- **A join, an `IN (SELECT ...)` or an `EXISTS` refuses a struct's field named with its table (`t.s.v`), as `JoinNestedColumn` (exit 1).** The binder told columns apart by the last part of the name, so where a table's alias was spelled like the struct, such a query could read another column of that name and answer wrongly. A query over one table reads struct fields as before.

- **A text column compared with a whole number compares as numbers.** `=`, `<>`, `IN` and `NOT IN` between a VARCHAR column and an unquoted whole number now read the text as BIGINT, as DuckDB does, where 0.6 compared it with the number's digits as text. Over a VARCHAR column `h`:

  - `h = 5000` over the rows `'5000'` and `'05000'` counted 1 and now counts 2.
  - `h = 5000` over a column that also holds `'abc'` counted 1 and is now refused: the text is no number.
  - `h > 5000` (and `<`, `<=`, `>=`, `BETWEEN`) answered by text order and is now refused by name.

  To keep 0.6's answers, quote the number: `h = '5000'` and `h > '5000'` compare as text in both versions. To compare as numbers, cast the column: `CAST(h AS BIGINT) > 5000`, or `TRY_CAST`, which makes a text that is no number NULL.

- **A column that the files of one query store as different types has one type for the whole query.** It used to be read by the first file's type, or each file by its own, so such a query could answer incorrectly, refuse, or depend on the order of the files. Now grouped, `DISTINCT`, filtered, joined, sorted and `SELECT *` queries read:

  | The files store | The query reads |
  |---|---|
  | signed integers of different widths | the wider one |
  | unsigned integers of different widths | the wider one, or BIGINT beside a UBIGINT whose values all fit |
  | signed and unsigned integers | BIGINT |
  | FLOAT and DOUBLE | DOUBLE |
  | integers and DOUBLE | DOUBLE |
  | TINYINT, SMALLINT, UTINYINT or USMALLINT, and FLOAT | DOUBLE |
  | DECIMALs of different precision or scale, with integers or without | the DECIMAL with digits enough for all of them, up to 38 |
  | a column that holds nothing but NULLs (Parquet's null type), and any other | the other's type |
  | text, and bytes of any length | BLOB |

  No value is rounded. A BIGINT or UBIGINT value that a DOUBLE cannot hold exactly stops the query with an error that names the file and the value (`IntegerNotDouble`). So does a UBIGINT value past the BIGINT maximum beside signed integers (`IntegerNotBigint`).

  A query that reads the values of any other mix is refused (`SchemaMismatch`), naming both files, their types and the CAST to use: FLOAT with an INTEGER, UINTEGER, BIGINT or UBIGINT, DECIMAL with FLOAT or DOUBLE, signed integers with a UBIGINT column whose statistics show a value past the BIGINT maximum, DECIMALs that need more than 38 digits, times or timestamps of different units or of which only one is in UTC, INT96 timestamps with any other, UUID with text or bytes, and BOOLEAN, text, dates or timestamps with anything else. `count(*)`, `count(x)`, `x IS NULL` and the query's other columns still answer. **DuckDB reads BOOLEAN beside an integer as that integer; zpq refuses it.** To read such files together, read each in its own `SELECT`, `CAST` the column there, and combine them with `UNION ALL`.

  Fan-out gives the same answers: where the workers' files store a column as two types, one worker reads every footer first and the coordinator sends the settled types to all of them. It refused FLOAT beside DOUBLE, and DECIMALs of different scales.

- **A join's keys may be integers of any two types.** A join, a semi-join or `IN (SELECT ...)` between, say, a UINTEGER key and a BIGINT key was refused when the two types read differently. It now compares the values, so 2^64 - 1 does not match -1.

- **Rows come from files that differ only in which columns may be NULL.** `SELECT *`, `ORDER BY` and a write to Parquet refused (`SchemaMismatch`) when one file declares a column REQUIRED and another OPTIONAL. They now read both, and a Parquet output declares the column OPTIONAL. Such a write decodes and encodes the files where a plain concatenation copies their bytes, so it still refuses a LIST or MAP column (`NestedReencodeNotSupported`).

- **UNION ALL combines a column whose two files spell its type differently.** A file with the old ConvertedType annotation (`TIMESTAMP_MICROS`, `UINT_32`, `JSON`, ...) beside one with the matching LogicalType was refused as `SetOperationTypes`; the two now count as one type, and the output keeps the first branch's annotation. Annotations that differ in meaning stay refused: a UTC-adjusted TIMESTAMP or TIME beside a local one, a DATE beside an integer, text beside JSON.

- **A date or time no longer compares with a number, nor with another unit, where DuckDB refuses it or zpq compared stored counts.** These queries answered, by the count of days, milliseconds or microseconds that the file stores, and are now refused with a message that says what to write:

  - A DATE, TIMESTAMP or TIME against a number, in `WHERE`, `CASE`, `IN`, `BETWEEN` or `HAVING` (`ts > 5`, `max(dt) >= 19782`), and `ts > '5'`: write the date (`ts > TIMESTAMP '2024-01-31 12:00:00'`, `dt > DATE '2024-01-31'`, `t > '12:00:00'`), or make the column a number: `epoch_us(ts) > 5`, or `epoch_ns(ts)` for the nanoseconds of an INT96 column.
  - A TIME column against a number column (`t > i`), as a DATE and a TIMESTAMP already were, and against `CAST(NULL AS DOUBLE)`, where DuckDB refuses `<` and `>` but answers `=` and `<>` with NULL: write `NULL`.
  - In `HAVING`, a date or time result against a number result (`max(ts) > max(i)`, `avg(t) = max(t)`): compare `max(epoch_us(ts))`.
  - In `HAVING`, two results of different types or units: a DATE and a TIMESTAMP, or a TIMESTAMP in milliseconds and one in microseconds. `WHERE` already refused the columns. Cast one: `max(CAST(dt AS TIMESTAMP)) = max(ts)`.

  `--filter` still reads a whole number against a date or time column as its stored count.

**Queries that now answer:**

- **A select item beside aggregates may be a literal, or computed from grouping keys, literals and aggregates:**
  `SELECT s, 'web' AS channel, a / 2, sum(v) ... GROUP BY s, a`, `SELECT 'x', count(*)`, `coalesce(s, 'all')` under
  ROLLUP, `CASE` or a function over aggregates. HAVING may compute from keys (`HAVING upper(s) = 'AB'`). A column that
  is neither grouped nor aggregated is still refused by name.

- **A subquery can stand for a value:** `WHERE x > (SELECT avg(y) FROM 'f.parquet')`, also in `HAVING`, `SELECT`, `CASE`, `BETWEEN` and an `IN` list. It may read the query's `WITH` tables. No row gives NULL, and more than one is refused (`SubqueryRows`). A subquery that reads a column of the query around it is refused by name, and so is a value zpq cannot compare yet: a FLOAT, a TIME, a timestamp with a time zone or nanoseconds, NaN or an infinity. TPC-H queries 11 and 15 and TPC-DS queries 24 and 44 now run.

- **A constant cast to its type works in a comparison:** `WHERE b > CAST(5 AS BIGINT)`, `s = CAST('a' AS VARCHAR)`, `flag = CAST(TRUE AS BOOLEAN)`. `HAVING` takes such constants too, a DATE, TIMESTAMP or BOOLEAN among them, and compares a TIMESTAMP with a result of any timestamp unit. So do a constant quotient (`n > 7 / 2`) and, in `HAVING`, constant arithmetic and `BETWEEN` two results (`sum(n) BETWEEN 1 AND count(*)`).

**Wrong answers fixed:**

- A join on two UBIGINT columns with a `GROUP BY` on the key printed keys past the BIGINT maximum as negative numbers.
- A FLOAT compared with a number now compares as DuckDB does, in `WHERE` and `HAVING`. With a DOUBLE constant (one with an exponent) it compares in DOUBLE: over a FLOAT 0.1, `f > 1e-1` found no row and `f = 1e-1` found one; it is the other way round. With an integer or DECIMAL, `HAVING` compares in FLOAT, as `WHERE` did: `max(f) = 0.1` and `max(f) = max(i)` dropped groups that are equal. `--filter` still rounds every number to FLOAT.
- An `IN` list or a `BETWEEN` that mixes a DOUBLE constant with other numbers compares in DOUBLE, as in DuckDB: `f IN (0.1, 5e0)` found a FLOAT 0.1.
- `HAVING` dropped groups where a DOUBLE result met a DECIMAL past 2^53, or a DECIMAL result a DOUBLE past 2^53 (`max(d) = 9007199254740993.000000`).
- A constant with a decimal point and more than 38 digits is a DOUBLE in a comparison with a DECIMAL or integer column, as in DuckDB. It was compared digit by digit.
- A DECIMAL with 19 to 22 digits after the point became an incorrect DOUBLE when its value was small (below about 0.0009 at 19 digits): `CAST(m AS DOUBLE)` of 0.0005 in a DECIMAL(38,19) gave -0.00059. `sqrt(m)`, arithmetic and comparisons with a DOUBLE, in `WHERE` and `HAVING` too, read the same value: `CAST(m AS DOUBLE) > 0.0` found none of the small positive rows. It affected 0.6.0 to 0.6.4.
- A CASE that gives a DECIMAL in one branch and a DOUBLE in another could be off in its last digit: 890044953920718.03 in a DECIMAL(18,2) came out as 890044953920718.1, not 890044953920718.0. It now gives the nearest DOUBLE, as `CAST(m AS DOUBLE)` does. `coalesce(DECIMAL, DOUBLE)` now converts from the exact DECIMAL unscaled value the same way.
- A DOUBLE or FLOAT from 2^126 (about 8.5e37) up to 10^38 fits a DECIMAL(38,0), but `TRY_CAST(x AS DECIMAL(38,0))` gave NULL and `CAST` refused it. The same holds for any scale where the value takes 38 digits. A DOUBLE that is a power of ten with more digits than the DECIMAL has no longer fits because its DOUBLE is slightly smaller: `TRY_CAST(1e23 AS DECIMAL(23,0))` on a DOUBLE column gave 99999999999999991611392 and is NULL, as in DuckDB.
- A TIME inside an expression was its stored count: `CAST(t AS VARCHAR)` gave `3723000000`, not `01:02:03`, and CASE, `coalesce`, `least` and `greatest` returned a BIGINT, with milliseconds and microseconds mixed as they were. They now return a TIME. Arithmetic on a TIME and `sum(t)`, which added the counts, are refused, as in DuckDB. `least` and `greatest` also take dates and timestamps now.
- A BLOB (`BYTE_ARRAY` without a STRING, ENUM or JSON annotation) inside an expression became a STRING column holding the raw bytes, which wrote invalid UTF-8 to Parquet. Expressions over a BLOB now keep its unannotated `BYTE_ARRAY` type; `CAST(b AS VARCHAR)` formats bytes as DuckDB 2.0 does (`\xHH` escapes), and `decode(b)` validates UTF-8 and returns VARCHAR. Text functions, `LIKE`, `||`, `string_agg` and comparisons continue to work on unannotated `BYTE_ARRAY` columns holding text.
- A UUID or unannotated `FIXED_LEN_BYTE_ARRAY(n)` inside an expression became a STRING column holding raw bytes (or was refused in hash joins, and failed with invalid UTF-8 in N:1 joins). UUID now stays UUID through CASE, `coalesce`, `least`, `greatest`, `min`, `max`, windows and joins, formats lowercase canonical `8-4-4-4-12` in `CAST(u AS VARCHAR)`, and refuses text functions, `||`, `decode`, `string_agg`, `LIKE` and mixed-type comparisons by name. Unannotated `FIXED_LEN_BYTE_ARRAY(n)` keeps its fixed width across matching branches, widens to BLOB when mixed or transformed, formats via `\xHH` in `CAST(... AS VARCHAR)`, and takes `decode()`.

## 0.6.4 — 2026-12-13

Bug fixes for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Wrong answers fixed:**

- A `WHERE` that combined `IS NOT NULL` with an expression, a join or an `IN (SELECT ...)` on the same column could return wrong counts, sums and groups. For example, `count(*)` with `WHERE v IS NOT NULL AND v % 5 = 3` could return 0. It affected 0.6.0 to 0.6.3 on files with page indexes, which includes files written by zpq. With `--trust-stats`, a range such as `v >= 0` in place of `IS NOT NULL` had the same effect.
- A `GROUP BY` with `count(*)` over a dictionary-coded key with a constant-false `WHERE` (such as `WHERE 1 = 2` or `WHERE 1 = 0`) could return every group with its full count instead of 0 rows, and `SELECT DISTINCT` over a dictionary-coded key with a constant-false `WHERE` could return every key instead of 0 rows.
- A `GROUP BY` with `count(DISTINCT ...)` and an `ORDER BY` term not in the `SELECT` list (such as `ORDER BY count(*) DESC` or `ORDER BY k` when `k` is omitted) could print and write an extra unnamed column.
- A scalar aggregate of a decimal or whole-number literal (such as `sum(1.50)`, `avg(-0.10)`, `sum(2)` or `min(1)`) alongside `HAVING` or a `DOUBLE` expression aggregate could return a wrong number or fail with a decimal overflow.

**Crashes and hangs fixed:**

- A join with two conditions, at least one of them on a text column (such as `f.v = d.k AND f.s = d.sk`), could crash when the `WHERE` also compared that column with an empty string (such as `f.s <> ''`) and the column was not dictionary-coded. It affected 0.6.0 to 0.6.3.
- Writing a CSV aggregate whose integer `sum()` exceeds 64 bits to Parquet (`-o out.parquet`) could crash or hang instead of returning `AggIntTooWide`; it now exits cleanly with that error, leaves no new output file behind, and leaves any existing output file untouched.
- A SQL join that returns, groups by, aggregates, or filters on a column of a joined table when the main input is read in pieces (such as an S3 input larger than 64 MiB) read past the end of the main file's column list while sizing its decode probe buffer, risking a crash from reading past mapped memory; joined columns have no chunk in the main file and are now skipped.

## 0.6.3 — 2026-11-29

Faster queries over many files and over AWS Cost and Usage Report (CUR) exports, and date functions on INT96 timestamps, for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Faster:**

- Aggregate queries can filter and group dictionary-encoded INT96 timestamps by code while preserving exact epoch nanoseconds.

- **A query over many local files parses their footers on several threads.** Each footer was parsed in turn on one thread before the scan, so a cold file's two metadata reads (its leading magic and its footer) waited one file at a time. They now wait beside each other on the query's threads (`-j`). On a 181-file cost-report month, a grouped count fell from about 110 to 49 ms cold and from 49 to 31 ms hot. Answers, error messages and exit codes are unchanged: a bad file is still named as the first one in input order. `ZPQ_FOOTER_PARSE=serial` parses on one thread, as before.

- **A GROUP BY of one dictionary-encoded string key with a float SUM or AVG runs about a third faster**, such as the top 20 parent resources by cost behind `IS NOT NULL`. It now groups by dictionary code when a row group holds more than 4096 keys, reads the summed DOUBLE columns (and a string argument) as dictionary codes when the filter is on the key itself, and uses the key's codes directly when the filter leaves no NULL key. Answers, including the bits of every float sum, are unchanged at every `-j`.

- **A GROUP BY with a DOUBLE sum or average over millions of groups merges its partial results on several threads.** To keep a float sum's bits the same at every `-j`, such a query folds fixed blocks of the input into tables of their own and merges them in input order. That merge ran on one thread into one table, and with millions of groups the other threads waited on it for most of the query. The merged groups are now split by key hash into parts, each merging the blocks in input order on whichever thread is free, so every group still adds its partial sums in the same order. Ranking 2.2 million resources by cost over a 181-file cost-report month fell from about 9.5 to 6.2 s. Answers are unchanged, and so is the memory a query needs: a scan the parts make too big for `--max-memory` runs again on one table, and an input that cannot be read twice (a windowed S3 read) keeps the one table. `ZPQ_ORDERED_PARTS=0` merges into one table, as before.

- **A GROUP BY of `date_trunc`, `CAST AS DATE` or `EXTRACT`/`date_part` of a dictionary-encoded INT96 timestamp groups by dictionary entry**, such as the daily cost trend `GROUP BY date_trunc('day', line_item_usage_start_date)`, with or without a filter on another column. The calendar function is evaluated once per dictionary entry instead of once per row, and entries that share a value (the hours of one day) share one group, so rows fold by dictionary code as a GROUP BY of the timestamp itself does. A row group whose dictionary holds an entry the function cannot read, or one it makes NULL (`TRY_CAST`), is evaluated per row, as are other functions of the column (`strftime`, arithmetic), a calendar key beside a computed key that is not one of these, calendar expressions in a WHERE, and INT64 TIMESTAMP and DATE columns. Answers, including the bits of every float sum, are unchanged at every `-j`. `ZPQ_ENCODED=0` evaluates per row.

- **`count(DISTINCT)` of a DECIMAL column keeps a value that fits 64 bits as a 64-bit key**, as it does an integer, however wide the column is stored. A GROUP BY's groups then keep a few values inline instead of each holding a set of 128-bit keys: `count(DISTINCT)` of a DECIMAL by a 10,000-value key runs about 20% faster than in 0.6.2, and INT96 timestamps, now read exactly, as fast as before. Values past 64 bits still count exactly beside the rest. Answers are unchanged. Known limitation: a `count(DISTINCT)` set holding values wider than 64 bits (wide DECIMALs, INT96 instants far from today) in a few large groups is up to about 40% slower than in 0.6.2.

**Queries that now answer:**

- **Calendar expressions accept Parquet INT96 timestamps.** Use `date_trunc`, `CAST AS DATE`, `CAST AS TIMESTAMP`,
  `EXTRACT`, `date_part` and `strftime` to filter, group, sort or aggregate INT96 data. Calendar operations keep the last
  nanosecond of a day on that day. Direct comparisons and min/max retain nanosecond precision. Unsupported forms
  name the function and INT96 in the diagnostic.

- Conditional expressions, grouping, CTEs, set operations and windows preserve INT96 nanoseconds.
  Whole-file copies preserve the original INT96 bytes. Re-encoded timestamp columns write TIMESTAMP_NS
  and report out-of-range instants. CASE rejects
  numeric branches mixed with INT96. An out-of-range INT96 becomes NULL under TRY_CAST to text.
  DATE and TIMESTAMP literals can appear on either side of a comparison with an INT96 column.

**Changed:**

- sum and avg over INT96 timestamp columns are refused by name. zpq 0.6.2 answered them as raw nanosecond numbers.

## 0.6.2 — 2026-11-27

Bug fixes and one performance improvement for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Wrong answers fixed:**

- **A bare `avg()` of a DECIMAL column compares its exact average in QUALIFY too, and a window function reads it as a DOUBLE.** `QUALIFY avg(x) = 0.333333` no longer keeps a group whose average is 1/3, whether the average is written out or named by its alias; before, QUALIFY compared the mean rounded to the printed scale. The same DOUBLE is read where a bare `avg()` sits beside a window function, as in `avg(x) + row_number() OVER (...)`, and where it is a window function's argument, as in `min(avg(x)) OVER ()` or `lag(avg(x)) OVER (ORDER BY g)`, as in DuckDB. `sum(avg(x))` and `avg(avg(x))` over a window are refused by name, as a window SUM or AVG of any DOUBLE is; before, they added the rounded means. What a bare `avg()` prints is unchanged.

- **Date parts of an infinite DATE or TIMESTAMP are NULL, and `date_trunc` of one keeps the infinity.** `year(t)` of an infinite TIMESTAMP was 294247 (or -290308), so `max(year(t))`, `count(year(t))`, `GROUP BY year(t)` and `WHERE year(t) > 2000` counted the infinite rows as years; they are now NULL, as in DuckDB. This covers every part (`year` through `microsecond`, `dayofweek`, `isodow`, `dayofyear`, `date_part` and `EXTRACT`) and every TIMESTAMP unit, with or without a time zone. A date part of an infinite DATE and `date_trunc` of an infinite DATE or TIMESTAMP answer instead of failing. With `-o`, a date-part column is now written as nullable (OPTIONAL) in every file, as `epoch` already is, because an infinite DATE or TIMESTAMP gives NULL.

- **`--format csv` prints an infinite DATE or TIMESTAMP as `infinity` or `-infinity`, as DuckDB does.** Before, it printed the stored value as a calendar date, such as `294247-01-10 04:00:54.775807`. JSON output is unchanged: it prints the stored integer.

- **On arm64 (Linux and Apple Silicon), an AVG of a DECIMAL wider than 4 digits gives the same DOUBLE as on x86_64.** The grouped, filtered and window AVG follows DuckDB's x87 `long double` division, which zpq now computes exactly in integers on every target. Before, the software 80-bit divide used outside x86 could miss its last bit. In a few cases that changed the double, so the mean of three 2.505s at DECIMAL(38,37) rounded to 2.51 where x86_64 and DuckDB give 2.5.

- **A DOUBLE or FLOAT `%` with no answer is `-nan` on every host.** `inf % 1.0`, `x % 0.0` and `x % -0.0` are the negative NaN DuckDB prints on x86_64 Linux; before, ARM builds printed `nan` there while x86 builds printed `-nan`. A NaN operand still keeps its sign, and nothing else about float formatting changes.

**Queries that now answer:**

- **An integer column compares exactly with a number that has a fraction or lies past its type.** `WHERE i8 > 5.5`, `WHERE i8 > CAST('5.5' AS DECIMAL(5,1))`, `WHERE i64 < 9223372036854775808` and `WHERE i32 < 3000000000` were refused as an invalid value in the filter; they answer as DuckDB does (`i8 > 5.5` is `i8 > 5`, and `i32 < 3000000000` holds for every row), in WHERE, HAVING and `--filter`, for signed and unsigned columns. A literal written as an exponent is a DOUBLE and is still refused.

- **`%` and `//` in a SQL WHERE run and match DuckDB.** Earlier notes and docs said a WHERE predicate refuses them; only the `--filter` flag does, and over aggregates they are still refused by name.

- **In a join, `WHERE d.flag = TRUE` (or `FALSE`) on a BOOLEAN column works.** The join planner read `TRUE` and `FALSE` as column names, so the query was refused as naming an unknown column; `WHERE d.flag` was unaffected.

**Crashes:**

- **A very long chain of operators in a query (`a OR b OR …`, `1 + 1 + …`, `s COLLATE c COLLATE c …`) no longer crashes zpq where it used to.** The parser builds such a chain at any length, but two steps after it walked the chain one stack frame per operator. Debug builds crashed from about 775 operators on Apple Silicon and 2,400 on x86_64, and optimized builds from about 60,000 (a 120 KB query). Debug builds now read chains of about 30,000 operators, and optimized builds several times longer than before; on Linux that is past the longest query a command line can hold. Other steps still take a little stack per operator, so on macOS, whose command line holds about 1 MB, a SELECT-list `+` chain of roughly 170,000 terms or more can still crash an optimized build. Results are unchanged, and no query that ran before is refused.

**Faster:**

- **A join's top rows by an integer, DATE or TIMESTAMP column of its probe table read only the row groups that can hold them.** `SELECT f.id, d.name FROM f JOIN d ON ... ORDER BY f.id LIMIT 20` first ranks the joined rows by `f.id` alone, which shows the key the 20th row has, then reads and groups only the rows no later than it, skipping every row group whose statistics put it after. On a 3-million-row probe in 25 row groups that joins by a composite string key, that is one row group read instead of all of them. The rows and their order are unchanged, ties and duplicates included. `ZPQ_JOIN_TOPK=0` turns it off.

**Clearer refusals:**

- **A `lag` or `lead` default outside an 8- or 16-bit column's range, or a negative one for an unsigned column, is refused by name.** `lag(i8, 1, 200)` over a TINYINT column failed as a decode error on zpq's own scratch file, and `lag(u32, 1, -1)` over an unsigned 32- or 64-bit column answered the type's maximum; both are now the `WindowDefaultType` refusal, where DuckDB raises a conversion error too.

- **`IGNORE NULLS` on a window function, QUALIFY beside ROLLUP, CUBE or GROUPING SETS, and a join over a CSV input are refused with a message that names them.** Each was documented as refused by name but printed "invalid SQL; check the syntax shown above" with nothing shown, or that the CSV was not a valid Parquet file.

- **The UPDATE refusal message says what UPDATE refuses.** It listed the options UPDATE accepts as if no others were allowed; it now names the ones it refuses: `--format`, `--limit`, `--explain`, `--codec`, `--bloom-filter`, `--profile` and `--profile-summary`.

**Documentation:**

- **The documentation says that an alias on a `COLUMNS(...)` item that expands to several columns is refused.** The alias names each of the columns, which makes duplicate output names, and zpq's output columns have distinct names.

## 0.6.1 — 2026-11-26

Bug fixes for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

- **A bare `avg()` of a DECIMAL column compares its exact average in HAVING, ORDER BY, the LIMIT cut, window PARTITION BY/ORDER BY and QUALIFY.** In those clauses (including ORDER BY expressions, aliases and positions), zpq compares the DOUBLE from the exact sum and count, as documented, and `ORDER BY avg_state(x)` over a DECIMAL ranks by the same value; before, it compared the mean rounded to the printed scale, so `HAVING avg(x) = 0.005` kept a group whose average was 1/201. What a bare `avg()` prints is unchanged, and an outer query that reads an average column from a CTE or subquery still sees the printed DECIMAL.

- **`round(x, n)` of a DOUBLE rounds the double's exact value at a halfway, half away from zero.** `round(CAST(2.675 AS DOUBLE), 2)` is 2.67 because that double is just below 2.675 (a DECIMAL literal such as `round(2.675, 2)` is exact and gives 2.68); before, zpq scaled and rounded, which could round in the incorrect direction at a halfway.

- **`date_part` and `epoch_us` of a TIMESTAMP_NS truncate to the microsecond instead of rounding.** The year of `1969-12-31 23:59:59.999999999` is 1969. Casts are unchanged.

- **The remainder of an integer type's minimum by -1 is 0 instead of an overflow error.** For example, `CAST(-128 AS TINYINT) % -1` is 0. Integer division `//` of the minimum by -1 is still an overflow error.

- **A timestamp earlier than about 290,309 BC prints and converts instead of being refused.** Values such as `290309-12-21 (BC) 23:59:59.999` print and convert.

- **DATE and TIMESTAMP literals and `CAST('…' AS DATE)` work as values in SQL expressions, and `DATE - DATE` is a BIGINT count of days.** They work in projections and aggregates, for example `SELECT date_diff('day', DATE '2024-01-01', day)`. A type error in an expression names the expression and its types instead of a bare "type mismatch in expression".

- **`zpq --help` describes CSV input accurately.** The help text states that aggregates read a CSV directly, instead of implying they need Parquet.

- **macOS: the zpq binary no longer exports weak symbols, so macOS no longer re-binds them on every launch.** On Apple Silicon, `zpq --version` goes from about 3.0 ms to 1.3 ms, and a short query is about 2 ms faster per run. The macOS builds of the TLS library (BoringSSL) are rebuilt with hidden symbols and no embedded build paths.

- **Builds: the build declares each optimized compile's memory per architecture, and the wasm32 build compiles again.** arm64 builds stay within a memory cap instead of being killed.

- **Development: the test suite checks answers against DuckDB 2.0.1 and runs natively on macOS.** The fanout and Lambda test servers use portable socket calls.

## 0.6.0 — 2026-11-21

- **Performance against 0.5.2 and the other engines.** On the release benchmark, geometric mean wall time is 0.97× zpq 0.5.2 cold and 0.98× hot, with no confirmed regressions, and every write case beats DuckDB 2.0.0 and Polars 2.1.0 in both lanes. Against DuckDB 2.0.0 on AWS S3, Cloudflare R2 and Backblaze B2, geometric mean wall time is 0.72×, 0.70× and 0.69×, with every timed answer verified. On the joins suite against DuckDB 2.0.0, geometric mean wall time is 0.44× cold and 0.41× hot locally, and 0.56× over S3 (RustFS).

- **Joins return rows, join on several key columns, and keep same-named columns apart.** A join without an aggregate answers its rows as DuckDB does, duplicates included, with ORDER BY, LIMIT and OFFSET; FLOAT and DOUBLE row items are refused by name for now. A join on two or more key columns binds them together, and falls back to its first key when the packed key would not fit in 63 bits. Two tables' same-named columns stay apart by their qualifiers. An ORDER BY name that is both a select alias and a qualified column sorts by the column, as DuckDB does, in joins and on single tables.

- **Joins accept more of the queries people write.** A glob or several files can be a join's probe table, EXTRACT works inside a join, USING joins two tables on one column, and a build side that isn't unique on its key no longer refuses when the other side is. Every join refusal now names the feature it lacks.

- **Joins carry DECIMAL dimension columns.** A DECIMAL column from a join's dimension side keeps its scale through filters, GROUP BY, aggregates and comparisons.

- **Joins carry dimension strings to the result cut, compare numeric dictionary codes across files, and probe dense keys in one pass.** Only the rows that survive LIMIT fetch their dimension strings, a numeric comparison reads each side's own dictionary, and a dense INNER or SEMI probe captures slots and narrows the selection together. An expression over two copies of a self-joined table's same-named column is refused by name.

- **Joins read NULLs in a dimension's columns, and join on string keys.** A build-side column holding NULLs answers as DuckDB does, and a join on a VARCHAR key matches by bytes. A fetched DATE or TIMESTAMP key keeps its type in CSV and Parquet output.

- **EXISTS and NOT EXISTS subqueries run as joins.** A correlated EXISTS becomes a semi join and NOT EXISTS an anti join, with SQL's NULL rules: NOT EXISTS ignores NULL keys where NOT IN does not.

- **Joins spend less CPU per row.** A small dimension table keeps its columns dictionary-coded, composite-key probes prefetch their hash slots, and DECIMAL columns compare with each other in 128-bit integers. On TPC-DS SF10, ds19 runs in 62 ms instead of 162 and ds23 in 83 ms instead of 153.

- **Joins keep a plain key plain.** A numeric build-side column stored PLAIN is no longer run through a dictionary just because the build's filter reads it.

- **Joins fetch later.** A dependent column is fetched as the scan reads it, and a fetched GROUP BY value waits for the LIMIT cut, so fewer rows are copied.

- **A join skips probe row groups its dimension's keys cannot match.** An inner or semi join on one integer or DATE key compares each probe row group's corroborated statistics with the range of keys the filtered dimension kept, and skips the groups wholly outside it. The TPC-DS inventory join reads 217 of 1,084 row groups instead of all of them, and over S3 sends 149 requests instead of 733. `--scan-all` turns it off.

- **Joins run over S3.** Tables on S3, or a mix of local and S3 tables, join as local ones do, with the same answers. A build side larger than the query's memory budget is refused by name.

- **Joins over S3 start sooner.** zpq reads each remote footer with one request, fetches a join's footers together and lists each glob once, so a small S3 join makes about half as many requests before it starts. The joins suite runs 9% faster over S3.

- **S3 joins start sooner and never mix object versions.** zpq reuses the footers and file tails its binder already read and checks every later read's ETag against them. A join over many small S3 files makes about half the requests, and an object replaced mid-query makes the join bind again once or fail with a named error. Stores that reject If-Match fall back to plain reads that are still checked.

- **Joins over S3 read about a third fewer bytes.** Outside Lambda, zpq sizes the gap it bridges between column chunks from the link's bandwidth shared across its requests in flight, so large S3 joins read about what DuckDB reads, and the joins suite runs 17% faster over S3. Lambda keeps its previous gap.

- **An S3 query keeps its connections for its whole run.** Binding, the join's lookup and probe, a re-planned join and CTE stages now share one set of S3 connections instead of each opening its own, so a query pays for each handshake once (a small Lahman join over S3: six connections to two, 15% faster).

- **Every S3 read checks the object's version.** A Parquet object replaced while zpq reads it now fails with a named error (`InputChanged`) instead of returning a mix of old and new data. This covers every query shape, including fan-out and Lambda, where workers must agree on each object's ETag before their results are merged. A store or proxy that drops the ETag from range responses now fails the query instead of risking a mixed answer.

- **S3 Express One Zone: directory buckets on zonal endpoints, CreateSession session credentials with one shared refresh, reads, writes and multipart with CRC32, and unsorted directory listings handled.**

- **S3 Express: a failed refresh thread no longer fails requests.** If the background session refresh can't start a thread, zpq keeps serving the still-valid cached session instead of failing the request.

- **S3 errors name the operation, bucket and key, report S3's own code and message with credentials redacted, and tell a missing multipart upload apart from a missing bucket.**

- **A small S3 read that fails reports the store's error.** A ranged GET whose error response was larger than the requested range reported BodyTooLarge. zpq now reads up to 1 MiB of the error document and names the store's code, message and object path, an endless error stream fails within about 2 MiB, and a SlowDown on a small read backs off and retries.

- **S3 globs read keys with `&`, `<` or `>`.** zpq decodes the XML escapes in S3 listings, so such a key no longer fails the glob with a 404, and a listing of more than 1,000 keys pages on when its continuation token holds such a character.

- **An S3 glob no longer reads files in subdirectories.** `*` stops at `/`, as it does for local files. Before, `s3://b/dir/p*.parquet` also read `dir/sub/p1.parquet` and counted its rows.

- **zpq builds for the browser again.** The wasm32-wasi build that runs the site's Playground now comes from mainline zpq, single-threaded or with a shared-memory thread pool. Native builds are unchanged.

- **Fan-out is native: `zpq fanout` and the Lambda coordinator mode plan, invoke and merge in Zig, replacing the Python coordinator.** Joins fan out too, by aligned key ranges from footer statistics or with a replicated small side. Invoke retries transient failures.

- **Lambda cold starts read less of the binary.** The Lambda build links the code a cold start runs first, in the order it runs, so a cold start touches about half as many blocks of the binary. Init falls by about 7 ms on arm64 and 16 ms on x86_64.

- **Fan-out and footer-only S3 queries no longer crash on large footers.** A footer-only S3 open kept its plan bound to a footer it had already freed. A Lambda fan-out over files with large footers could crash its workers, and `--explain` or `LIMIT 0` over S3 could crash or print freed memory. The footer cache also hands out copies now, so a concurrent update can't free an entry still in use.

- **A cold scan reads its first row groups ahead.** The first claim now asks the kernel for the opening row groups up front instead of leaving the first workers to fault them in one read at a time, so short cold aggregates no longer depend on a lucky startup stall, as they did in 0.5.2: about 15% faster where the device reads ahead little (128 KiB), about 5% where it reads ahead 1 MiB.

- **Scans count and group faster, and footers parse in place.** Histogram columns fold their entries once and count codes in cache-sized lanes, a lone GROUP BY key is filtered once per dictionary entry, and a footer parses in place into one block. On a Ryzen 9 9950X desktop, ClickBench q7 runs 39% faster hot and 28% cold, q2 25% and 17%, and q29 23% and 14%.

- **A GROUP BY scan no longer pays for code it doesn't run.** The lone-key dictionary filter is compiled only into the scans that use it, which brings the long-string COUNT(DISTINCT) cells back to 0.5.2's speed while keeping 0.6.0's gains on filtered lone-key counts.

- **An unordered GROUP BY … LIMIT builds only the groups it returns.** Without ORDER BY or HAVING, a dense GROUP BY with LIMIT n [OFFSET m] keeps the first n+m groups in first-appearance order straight from its lanes instead of building them all.

- **q06-style composite GROUP BY with SUM is faster: dense keys sum straight into lanes.**

- **Joins decode in L2-sized slices, and cold scans no longer stall on memory mapping.**

- **Fewer memory-map calls in hot loops, so cold scans don't stall behind their own reads.**

- **Local reads share one admission budget per device, so spinning and unknown storage read in order. Outputs sync their directory after the atomic rename. A failing disk ends a query with a clear error naming the file and offset.**

- **Re-encoding writes of wide rows are faster again.** A write with more columns than encode workers used to encode only a quarter of the workers' row groups at a time, so most turns sat idle behind each group's slowest column. It now encodes one row group per worker, within the same memory share. Output bytes don't change. On a 16-thread placement, bench100 W4 (14 columns, filter, zstd) went from 218 to 173 ms, and an SF10 lineitem re-encode from 6.2 to 4.5 s (zstd).

- **Compaction keeps merged row groups within the row and byte targets, and copies a group that can't merge as it stands.** Rewriting DuckDB's 122,880-row groups no longer pairs them into 245,760-row groups.

- **Compaction coalesces small row groups by merging their pages, without re-encoding: DuckDB-like row groups at 2-4x DuckDB's speed.** Row groups already near the target are still byte-copied.

- **Copy and compaction no longer add Bloom filters nobody asked for.**

- **`SELECT *` beside other items is refused instead of answered incorrectly.** `SELECT *, a + 1 AS one` silently dropped `one` (since 0.5.1); zpq now refuses it by name. List the columns instead.

- **Fixed: statistics for variable-width BYTE_ARRAY DECIMAL were compared in the wrong byte order, which could make readers skip matching rows.** zpq now ignores BYTE_ARRAY DECIMAL statistics written by zpq before 0.6.0, on read, copy and recompression.

- **UPDATE reports RollbackFailed and InputChanged correctly.**

- **A parallel top-k cut that runs out of memory retries on one worker instead of refusing.**

- **zpq-check no longer crashes printing errors in fresh-case runs.**

- **Release archives ship every guide the manual references.**

- **A WHERE comparing two columns no longer fails when the output is Parquet and either column is dictionary-encoded.**

- **macOS: CSV reads no longer hit SIGSYS.**

- **Native Windows x86_64: the CLI, Parquet reads and writes, S3 and TLS with system certificates, Unicode and verbatim (`\\?\`) paths, and a release zip.**

- **zpq reads CSV.** A local `.csv`, `.tsv` or `.txt` file (or any file with `--input-format csv`) is parsed in parallel
  chunks. It can be written to Parquet whole or with `--columns`, `--filter`, `--select` and SQL `SELECT ... WHERE`, or
  aggregated with `GROUP BY`, `HAVING`, `FILTER (WHERE ...)` and `DISTINCT` as the file is parsed. The answer is the
  same one the query gives over the Parquet it writes, at every `-j`.
  - A column's type holds every value exactly, or the column is text: BIGINT, DECIMAL up to 38 digits, DOUBLE only
    where its text round-trips, DATE, TIMESTAMP (with time zone), BOOLEAN. `02134` stays text and a decimal stays
    DECIMAL. When a value past the sample doesn't fit its column's type, the column widens and the query starts again;
    `--csv-strict` and `--csv-types` refuse instead.
  - RFC 4180 quoting, LF or CRLF, a BOM, and a sniffed `,` tab `;` `|` delimiter and header (`--csv-delimiter`,
    `--csv-header`, `--csv-null`). A malformed field, a record with the wrong number of fields, UTF-16 and backslash
    escapes are refused with the line, byte and column.
  - `ORDER BY`, `LIMIT`, `OFFSET`, joins, more than one input and S3 CSV input are refused by name; write the Parquet
    first. Everything a CSV query holds is drawn from `--max-memory`.

- **Faster CSV aggregates.** A CSV aggregate's chunks parse into pooled per-worker arenas, fold without copies and drop their pages behind them, and a one-byte string's dictionary code is its byte.

- **SQL: non-recursive `WITH` CTEs and subqueries in FROM (derived tables), with column lists, nesting and joins.** A `SELECT *` filter of one file is inlined into the query that reads it; anything else read runs once into a scratch Parquet file. `WITH RECURSIVE`, `LATERAL` and circular or duplicate CTEs are refused by name.

- **`percent_rank`, `cume_dist` and RANGE frames with an offset.** `percent_rank()` and `cume_dist()` answer with DuckDB's
  formulas (the rows before the row's peers over the partition's other rows; the rows up to the last peer over all of them), and a
  `RANGE BETWEEN n PRECEDING / FOLLOWING` frame reaches by its ORDER BY key: a whole number or a decimal on an integer, DECIMAL,
  DOUBLE or DATE key, an `INTERVAL` on a DATE or TIMESTAMP key, added in the key's type as DuckDB adds it (a TINYINT key is a
  `WindowRangeOverflow` at 127, `200 PRECEDING` on it adds in INTEGER, a decimal offset with more decimals than the key's 38
  digits leave is rounded as DuckDB rounds it), a NULL key framing its own peers. DuckDB's limits hold:
  a DECIMAL key's bound and an integer key's fractional offset are checked against its 38 digits (`WindowRangeOverflow`,
  `WindowRangeCast`), and a DATE's offset is an INTEGER whose day delta stays within the days a DATE holds (`WindowRangeKey`,
  `WindowRangeOverflow`). Checked against DuckDB 2.0.0 on 2,150 fuzzed queries, 0 differences, and in
  `tools/check/cases/sql_windows.json`.

- **Review fixes for the SQL scalar functions.** Integer overflow checks (`+ - * % //` at the SQL type DuckDB resolves)
  now apply in a GROUP BY key and under a function or `coalesce` too, as they do in a bare expression. The remainder
  or quotient of DECIMALs that falls back to DOUBLE converts each DECIMAL to the nearest double, so equal values stay
  equal (`0.100 % 0.1000000000000000000000000000000000000` was 0.1, it is 0). `make_date(2020, m, d)` over nullable
  columns no longer writes an unreadable Parquet column. `CAST(t AS DATE)` of a TIMESTAMP_MS past the range of
  microseconds is a conversion error instead of a wrapped date, as is a TIMESTAMP_MS before 290309-12-22 (BC) cast to a
  TIMESTAMP. TIMESTAMP_NS reaches microseconds to the nearest in `date_trunc` and `date_part` as in a cast; a UTC-adjusted
  TIMESTAMP_NS casts to a DATE from its nanosecond. **Now refused by name** (they answered wrongly or in a type DuckDB
  does not have): `coalesce` of times of different kinds, `date_trunc`, `date_part`, `date_diff` and a cast to TIMESTAMP
  of a UTC-adjusted TIMESTAMP_NS, and `date_diff` between UTC-adjusted microseconds, nanoseconds and UTC-adjusted
  nanoseconds. Nested block comments are read whole, and an unterminated one is a parse error.

- **WHERE compares two expressions in SQL.** `l_commitdate < l_receiptdate`, `l_extendedprice * (1 - l_discount) >
  50000`, `abs(a - 25) < z`, `30 < a + b`, and the same under AND, OR and NOT, in a single-table query, a join's probe
  or build side, a LEFT JOIN's ON and an `IN (SELECT ...)`, now run and match DuckDB (PDS-H q12 among them).
  - Numbers compare exactly unless one side is DOUBLE, strings byte by byte, and times only with times in the same
    unit.
  - A string against a number, or a DATE against a TIMESTAMP, is refused as a type mismatch.
  - A side of FLOAT arithmetic (`f + i`, `round(f)`) is refused by name: SQL rounds each step to FLOAT, and zpq
    computes in DOUBLE. A FLOAT column, and abs, coalesce, least, greatest, floor, ceil or CASE of FLOATs alone,
    compare as FLOAT.
  - Each side is evaluated over the rows earlier conjuncts kept.
  - No statistic prunes such a comparison yet.
  - LIKE, IN and BETWEEN, FILTER clauses and CASE conditions still take literals on their value side.

- **Row-level math and date parts in SQL.** `floor`, `ceil`, `sqrt`, `round(x, n)`, `least` and `greatest` over a column or
  expression, and `year`, `month`, `day`, `hour`, `minute`, `second`, `quarter`, `week`, `dayofweek`, `isodow` and
  `dayofyear` of a date or timestamp, in a SELECT, an aggregate argument or a GROUP BY key, match DuckDB (a DECIMAL keeps
  DECIMAL(p, 0) after `floor`, an integer floors to a DOUBLE, `least` skips NULLs, `sqrt` of a negative is NaN).

- **Aggregate review fixes.** `approx_count_distinct` of a TIMESTAMP_MS column hashes it as the microsecond timestamp DuckDB
  reads it as (it hashed the raw milliseconds: 978 where DuckDB answers 991). Grouped `arg_max` and `arg_min` merge their
  partials in input order, so the first row of a tie wins at every `-j` (a later row won at `-j4` and up). A computed
  argument over a dictionary-coded column (`arg_max(coalesce(s, s), id)`) no longer aborts. A FLOAT computed from a
  column (`quantile_cont(coalesce(fl, fl), q)`, `arg_max(fl + fl, id)`), which would answer DOUBLE where DuckDB's is
  FLOAT, is refused by name.

- **`arg_max` and `arg_min` in SQL.** `arg_max(arg, val)`, `arg_min(arg, val)` and their aliases `max_by`, `min_by`,
  `argmax`, `argmin` over integers, dates and times, DOUBLEs, FLOATs and text (ordered by those or a DECIMAL), scalar or
  per group, with a FILTER, answer in the type of `arg` what DuckDB does, with the first row of the scan winning a tie
  (the same at every `-j`; DuckDB's own tie varies with its threads). A DECIMAL `arg`, a BOOLEAN, an unsigned 64-bit
  `arg`, the three-argument list form and `DISTINCT` are refused by name.

- **`string_agg` in SQL.** `string_agg(text [, sep])` (and `group_concat`, `listagg`) over a text column or expression,
  scalar or per group, with a FILTER, answers the texts of the group in the order of the file (the same at every `-j`),
  joined by a constant separator; NULL over none. A non-text argument, a non-constant separator and `DISTINCT` are
  refused by name.

- **`median` and `quantile_cont` in SQL.** `median(x)` and `quantile_cont(x, q)` over an integer or DOUBLE column or
  expression, scalar or per group, with a FILTER, in a SELECT, HAVING or ORDER BY, answer the DOUBLE DuckDB does, bit for
  bit (NaN sorts last, infinities interpolate, NULLs are skipped), the same at every `-j`; equal to DuckDB on four
  columns of the 100-million-row ClickBench table. A FLOAT, DECIMAL, date, BOOLEAN or text argument, a negative,
  over-1 or non-constant quantile, and `quantile_disc` / `quantile` are refused by name. The values live in memory (8
  bytes each) against `--max-memory`.

- **`approx_count_distinct` in SQL.** `approx_count_distinct(col)` over a bare column, scalar or per group, with a FILTER,
  in a SELECT, HAVING or ORDER BY, answers the number DuckDB does: the same HyperLogLog (1024 registers, DuckDB's hash
  of each type) and estimator, merged by register maximum, so it does not depend on `-j` (identical to DuckDB on all of
  ClickBench's hits for eight columns of seven types). An expression argument and TIME, UUID, INTERVAL and INT96 columns
  are refused by name. A grouped sketch is 1 KB per group and counts against `--max-memory`.

- **`var_samp`, `var_pop`, `stddev_samp` and their aliases `variance` and `stddev` in SQL.** Over an integer, float or
  DECIMAL column or expression, scalar or per group, with a FILTER, in a SELECT, HAVING or ORDER BY. They fold Welford's
  running mean as DuckDB 2.0 does (bit for bit within a row group) and combine row groups in file order, so the answer
  is the same at every `-j`; across row groups DuckDB's own digits vary with its threads. `DISTINCT` and date, BOOLEAN
  and text arguments are refused by name.

- **`bool_or` and `bool_and` in SQL.** Over a BOOLEAN column, in a SELECT, with a FILTER or per group, they match DuckDB
  (NULL over no values); any other argument is refused by name.

- **`strftime` in SQL.** `strftime(t, format)` of a DATE or TIMESTAMP (a constant format of DuckDB's specifiers) runs in a
  SELECT, an aggregate argument or a GROUP BY key and matches DuckDB, including its year padding, week fields and
  `infinity`. An unknown specifier, an empty format and a TIMESTAMP_NS argument are refused by name.

- **Three-argument `make_date` and `date_diff` in SQL.** `make_date(year, month, day)` and `date_diff(part, start, end)`
  (also `datediff`) run over dates and timestamps of any unit, in a SELECT, an aggregate argument or a GROUP BY key, and
  match DuckDB, including its boundary counting (a month between 01-31 and 02-01), its weeks and its error for a date
  that is not one.

- **`split_part` and `regexp_extract` in SQL.** `split_part(s, sep, n)` and `regexp_extract(s, pattern [, group [,
  options]])` run over a text column or expression, in a SELECT, an aggregate or a GROUP BY key, and match DuckDB, each
  distinct text once. The separator, pattern, group and options are constants; the group-name list form is refused.

- **`%`, `//` and integer arithmetic typed as DuckDB types it.** `a % b` and `a // b` (DuckDB's integer division) run
  over integers, DOUBLEs and DECIMALs in a SELECT, an aggregate argument or a GROUP BY key and match DuckDB. Integer `+`,
  `-`, `*`, `%` and `//` now take the SQL type DuckDB resolves for the pair and raise its overflow error where the
  result leaves it (`SMALLINT 32767 + TINYINT 127` was answered as 32894). **Changed answer:** `/` between integers is a
  DOUBLE division, as in DuckDB (`7 / 2` is 3.5, where it was truncated to 3); write `//` for the integer division.
  `%` or `//` in a WHERE predicate or over aggregates, and of a date or text, are still refused by name.

- **Date and timestamp casts, and typed computed times.** `CAST(t AS DATE)` and `CAST(x AS TIMESTAMP)` (also `::` and
  `DATETIME`) convert between a DATE and a TIMESTAMP in any unit, in a SELECT, an aggregate argument or a GROUP BY key,
  and match DuckDB (a day is the floor, before 1970 too; TIMESTAMP_NS reaches microseconds to the nearest; a DATE past the
  TIMESTAMP range is a conversion error). A computed `date_trunc`, `epoch_ms`, cast or `coalesce` of timestamps used to
  leave as a plain INT64 in Parquet; it is now the TIMESTAMP it is (its unit, UTC-adjusted or not) in a row, a group key
  and a `min` or `max`, as a computed DATE already was.

- **`TRY_CAST`, and text read as a number, in SQL.** `TRY_CAST(x AS type)` (any cast zpq makes) is NULL where `CAST` would
  stop the query, in a SELECT, an aggregate argument or a GROUP BY key. `CAST` and `TRY_CAST` of a text to TINYINT,
  SMALLINT, INTEGER, BIGINT or DOUBLE read it as DuckDB 2.0 does (whitespace, `+`, `0x`/`0b`, `_` between digits, `1.5`
  and `1e3` as integers rounded half away from zero, `inf`/`nan`), checked against DuckDB on 64,000 generated strings;
  a text that is no number is a `ConversionInvalid` error for `CAST`. A text to DECIMAL, DATE or TIMESTAMP is still
  refused by name.

- **More scalar functions in SQL.** `t.g` for the query's one table (it failed as an unknown column); `epoch`, `epoch_ms`,
  `epoch_us`, `epoch_ns` and `EXTRACT(epoch FROM ...)` of a DATE or TIMESTAMP (the TIMESTAMP WITH TIME ZONE double differs
  from a TIMESTAMP's, as DuckDB's does); `cbrt`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `degrees`, `radians`, `atan2`, `sign`
  and `trunc` (fuzzed against DuckDB on 140,000 rows each); `starts_with`, `ends_with`, `contains` and `regexp_matches` as
  BOOLEANs, in WHERE too; `dayname`, `monthname`, `last_day`, `weekofyear`, `strpos`, `concat_ws` and `mod`; `ascii`, `chr`,
  `repeat` and `position(needle IN s)`. `ln`, `exp`, `pow`,
  `sin` and their kin stay refused: DuckDB's math library differs from a current one's in the last digit for many inputs.

- **QUALIFY, `SELECT *` beside window calls, `ntile`, `first_value`, `last_value` and `nth_value`.** The usual `row_number() OVER (PARTITION
  BY g ORDER BY x) <= N` shape runs, with the aliases of select items usable in it, as DuckDB binds them (a column of the table first, then the
  last item of that alias; in a call or a window's argument too); `SELECT *` (and `* EXCLUDE (..)`) expands to
  the table's columns. Checked against DuckDB 2.0.0 on ~900 fuzzed queries.

- **Window functions in SQL.** `row_number()`, `rank()`, `dense_rank()`, `lag` / `lead`, and `sum`, `count`, `avg`, `min`, `max`
  `OVER (PARTITION BY .. ORDER BY .. [ROWS BETWEEN ..])` (the default frame and `ROWS` frames), over rows or over a GROUP BY's
  output, in expressions, with ORDER BY / LIMIT, match DuckDB 2.0.0 (fuzzed on ~1,000 queries). The query runs as stages, as set
  operations do: the rows sorted by the window's keys into a scratch Parquet file, a pass that adds the window columns, and the query
  over the result. Each pass sorts a view of the rows itself and writes them back in input order, so a query with no ORDER BY returns
  its rows as its input had them; the intermediate is held in memory, drawn on a ledger against `--max-memory`. `sum` / `avg` of a DOUBLE and the other frame
  shapes (`GROUPS`, `EXCLUDE`) are refused by name.

- **Unaliased computed columns are named as DuckDB names them.** `SELECT id, id + 1, upper(s) FROM t ORDER BY id` was refused
  as `missing --output or --aggregate`; its columns are now `id`, `(id + 1)` and `upper(s)`. Names were checked against DuckDB on
  over 500 generated expressions. What zpq rewrites before it reads, or prints differently from DuckDB (`CASE`, `//`, `EXTRACT`,
  `POSITION`, `TRY_CAST`, a qualified column), is refused as `SelectAliasRequired` until it has an alias.

- **`COLUMNS('regex')`, `COLUMNS(*)` and `COLUMNS(* EXCLUDE (...))` in SQL**: `SELECT max(COLUMNS('^l_.*date')) FROM lineitem`
  runs, each matching column an output named after it, as DuckDB's.

- **`ROLLUP`, `CUBE`, `GROUPING SETS` and `GROUPING()` in SQL** (`zpq query --query`): `GROUP BY ROLLUP (a, b)`, `CUBE (a, b)`,
  `GROUPING SETS ((a), (b), ())` and their products with plain keys match DuckDB, including the NULL a key takes in a set
  that leaves it out (in the key's own type), `GROUPING` / `GROUPING_ID`, HAVING per set and the grand-total row over no
  input. Each set is one GROUP BY query and the sets are combined as a UNION ALL, so an input is scanned once per set.
  It was `ColumnMustBeGrouped` (ROLLUP, CUBE) or a parse error (GROUPING SETS).

- **`UNION [ALL]`, `INTERSECT` and `EXCEPT` in SQL** (`zpq query --query`), of any SELECTs zpq runs alone, with DuckDB's
  precedence, parentheses, NULL, NaN and zero semantics and one ORDER BY / LIMIT / OFFSET for the whole result. Each SELECT
  runs to a scratch Parquet file and the operator is a query over those files; column types must be equal, integers of
  any width, or an integer with a DOUBLE, and anything else is refused by name (`SetOperationTypes`, `-Columns`,
  `-Nullability`, `-All`, `-ByName`, `-Order`, `-Nesting`). The result may not overwrite a file a branch reads (as for a plain
  query), each branch releases its tables before the next, and a trailing `OFFSET` may stand without a `LIMIT` or precede
  it. It was `UnsupportedStatement`. See docs/capabilities.md.

- **`CAST(x AS VARCHAR)` of a number, BOOLEAN, DECIMAL, DATE or TIMESTAMP in SQL** (also `TEXT`, `STRING`, `VARCHAR(n)`,
  `x::VARCHAR` and `TRY_CAST`), in a SELECT, an aggregate argument (`min`, `max`, `count(DISTINCT ...)`) or a GROUP BY key,
  prints the value as DuckDB 2.0 does: a DOUBLE by its shortest digits (`1e+16`, `5e-324`, `nan`, `-0.0`), a DECIMAL at its
  scale, a year before 1 as `(BC)`, a fraction cut of trailing zeros, `+00` after a UTC-adjusted time. A FLOAT column prints
  as DuckDB's own formatter does, which settles on non-shortest digits for ties such as `-521345.625`; zpq ports that
  formatter step for step. Checked against DuckDB on 300,000 generated DOUBLEs, 300,000 FLOATs and 24,000
  values of each other type. A cast of an expression computed from a FLOAT (DuckDB computes it in single precision) and of an INT96 timestamp
  is refused by name. It was `type mismatch in expression` for every non-text argument. A NaN prints with its sign
  (`-nan` for `inf - inf`, `sqrt(-1)` and the text `-nan`, as DuckDB does). `-x` of a DOUBLE now flips the sign bit as
  DuckDB's does (it gave 0.0 for 0.0, and left a NaN's sign alone). A TIMESTAMP_MS whose microseconds overflow, and a
  TIMESTAMP that is not UTC-adjusted below 290309-12-22 (BC), are conversion errors in text, as in DuckDB (a UTC-adjusted
  one prints; the infinite millisecond counts are `infinity`); `approx_count_distinct` of the infinite millisecond counts
  hashes them as the infinite microsecond timestamps instead of failing. A `TRY_CAST` inside another (`TRY_CAST(TRY_CAST(s AS INTEGER) AS DOUBLE)`) was left as an unknown function.

- **Numeric casts in SQL.** `CAST(x AS TINYINT | SMALLINT | INTEGER | BIGINT | DOUBLE | DECIMAL(p, s))` and `x::TYPE`
  over a number, in a SELECT, an aggregate argument or a GROUP BY key, match DuckDB, including its rounding (a DECIMAL
  half away from zero, a DOUBLE to an integer half to even) and its conversion error for a value that does not fit.
  `CAST(... AS FLOAT | TIMESTAMPTZ)` and a text cast to a number are still refused by name.

- **String functions in SQL.** `length`, `substring` / `substr`, `left`, `right`, `upper` / `lower`, `trim` / `ltrim` /
  `rtrim`, `replace` and `lpad` / `rpad` run over a text column or expression, in a SELECT, an aggregate or a GROUP BY
  key, and match DuckDB (characters are code points; a negative `substring` length reads backwards; `upper` and `lower`
  map one code point to one with DuckDB's table, generated by `tools/gen_case_map.py`). `concat(a, b, ...)` (NULL as
  empty text), `ifnull(a, b)`, `substring(x FROM a FOR b)` and `coalesce(double_col, 0.0)` work too. Each distinct text is computed once, and
  a dictionary-coded column once per entry. Arguments after the text must be constants.

- **`nullif` and `abs` in SQL.** `nullif(col, literal)` and `abs(x)` of an integer, DOUBLE or DECIMAL expression (in a
  SELECT, inside an aggregate or as a GROUP BY key) and `nullif(x, y)` and `abs(x)` over aggregates
  (`sum(a) / nullif(sum(b), 0)`) now run and match DuckDB, including its overflow error for the minimum of an integer
  type. A non-column or non-literal in `nullif`, and `abs` of text, are refused by name.

- **Expressions over aggregates in SQL.** `sum(a) / sum(b)`, `100 * sum(CASE ...) / sum(...)`, `round(avg(x), 2)`,
  `sum(a) + sum(b)` and their kin now run as a SELECT item, in `HAVING` (`sum(a) > avg(a) * 1000`, also a result
  against another result) and in `ORDER BY` (`ORDER BY sum(a) / count(*) DESC`), with or without GROUP BY. Each is computed
  once per group from the group's aggregates, typed as DuckDB types it (exact `+ - *` over integers and DECIMALs, `/` in
  DOUBLE, `round` half away from zero) and matches DuckDB. Integer results are checked in the SQL type DuckDB gives
  the operation (`count(*) + 9223372036854775807` and `max(int32_col) + 2147483647` overflow, as there), an AVG is
  computed from the exact sum and count in the DOUBLE DuckDB's own plan gives (grouped or filtered: its `long double`
  finalizer; otherwise the sum cast to a double, then divided), `round` keeps an infinity or NaN, and a DECIMAL `round`
  that leaves the result's precision (`round(sum(d), -1)` of 38 nines) is an overflow error. A scan strategy that cuts groups early stands aside for such
  a query. `%`, `||`, other functions and CASE inside the expression are refused by name.

- **SELECT sugar in SQL.** `SELECT DISTINCT a, b` (one group per distinct row, NULLs together), `GROUP BY ALL`, `ORDER BY ... NULLS FIRST
  | LAST` (on aggregate results and on plain rows with a `LIMIT`; a row group whose statistics cannot bound its NULLs is
  read), `ORDER BY` an expression of the GROUP BY keys, the simple `CASE c WHEN v THEN ...` over a column and literals, and
  `[NOT] ILIKE` with an ASCII pattern now run and match DuckDB. `DISTINCT` with an aggregate, `*` or a GROUP BY, and
  `DISTINCT ON`, are refused by name.

- **Typed literals and constant folding in SQL.** `DATE '1998-09-02'`, `TIMESTAMP '..'`, `CAST('..' AS date | timestamp |
  decimal)`, `'..'::DATE`, `DATE '1998-12-01' - INTERVAL '90' DAY` and constant arithmetic such as `.06 - 0.01` now fold at
  parse time into the literal a filter already takes, so row-group pruning is as before. TPC-H Q1 and Q6 in standard
  SQL (DuckDB's text and the specification's) run and match DuckDB. A typed literal against a column of another kind, an
  INTERVAL anywhere else and a fraction of a whole-number unit are refused by name, never answered. Constants keep DuckDB's
  types and ranges: an integer takes the narrowest type that holds it after its sign, an INTERVAL component its field's width,
  a TIMESTAMP its year-294247 limit, a decimal its 38 digits, and what DuckDB refuses is refused, never wrapped or aborted on.

- **Zig 0.17.1: the pins name it.** `build.zig.zon`'s minimum, `.zig-version`, the CI and release workflows, `just bootstrap` and the docs move from 0.17.0, and bootstrap now checks the tarball against ziglang.org's published sha256 before unpacking it. Any 0.17.x release from 0.17.1 on builds zpq.

- **Tests honor ZPQ_TEST_PARQUET_DIR: every place zpq's tests write Parquet scratch goes under it.**

## 0.5.2 — 2026-11-11

- **Performance against 0.5.1 and the other engines.** On the release benchmark (464 queries: ClickBench, PDS-H and
  390 synthetic aggregation cases, a fresh process per query, three repetitions, Ryzen 9 9950X), with 0.5.1, DuckDB
  2.0.0 and Polars 2.0.0 timed in the same sessions, 0.5.2's geometric mean is 0.980× 0.5.1's time hot and 0.964×
  cold. Hot, zpq 0.5.2 is faster than DuckDB 2.0.0 on 461 of the 464 queries and faster than Polars 2.0.0 on 450 of
  the 455 where Polars' answer validated, and never more than 1.5× behind either. Two queries are slower than in
  0.5.1, both accepted for this release: the study's `card10/q08_cd_k` cold, 9.7 to 10.3 ms (+6.3%), and the
  `bench100/W4_filter_all_zstd` write hot, 170.6 to 192.9 ms (+13.1%).
  **Correction (December 2026).** The DuckDB times in this comparison included about 6 to 8 ms per query for the
  Python script that started DuckDB. Without that startup time, we estimate that zpq was faster on 458 of the 464
  queries.
- **Two-key GROUP BY counts and sums are faster at the default thread count.** An exact `GROUP BY a, b` with
  `count(*)` or an integer `sum` now runs on one worker per L2 cache when more workers would push it off the dense plan,
  and the merge of the workers' tables runs in parallel. `--threads N` keeps the plan it had.
- **`LIKE` filters with a `MIN`, `MAX` or `COUNT(DISTINCT)` of the same string column read it once.** When a cheaper
  condition runs first, zpq now keeps the strings it already decoded for the rows that pass and replays them for the
  aggregate instead of reading those pages again. In the release benchmark (hot, a fresh process per query), ClickBench
  Q21 went from 574 to 320 ms and Q22 from 784 to 441 ms against 0.5.1.
- **Re-encoded files read faster than the original.** Dictionary data pages are sized by their packed index bytes
  rather than a fixed row count, and integer pages choose PLAIN or DELTA_BINARY_PACKED by compressing a sample of the
  first page both ways. For strings, the v2 writer used to send a column to a dictionary only while the dictionary
  stayed within 1 MiB, so wide columns such as ClickBench's URL and Title, whose values repeat just as often, fell to
  DELTA_BYTE_ARRAY, which the readers we measured decode slower than PLAIN. A dictionary may now hold up to a quarter
  of the values' bytes (still 1 MiB at least, never more than one dictionary page holds, and still a quarter or fewer
  distinct values), and the other strings are PLAIN unless DELTA_BYTE_ARRAY or DELTA_LENGTH_BYTE_ARRAY saves bytes
  after the codec (half for DELTA_BYTE_ARRAY, any for DELTA_LENGTH_BYTE_ARRAY), judged on the chunk's first page. In
  the release read-back benchmark (full-column reads, hot, 16 threads), DuckDB 2.0.0 reads the default v2 Snappy
  re-encode of the ClickBench `hits_0` shard 2.78× faster than the original and 1.28× faster than 0.5.1's re-encode,
  and Polars 2.1.0 1.82× and 1.18×. On TPC-H SF1 lineitem, DuckDB reads it 1.39× faster than the original; Polars
  reads it at about the original's speed (1.09× at 16 threads, 0.99× on one). Values don't change; file bytes do.
- **Writes take one pass for column statistics.** A column chunk's statistics are merged from its pages' instead of
  read from a second scan of the values: the same statistics, with less CPU per write.
- **String filters read dictionaries, not rows.** A filter on a dictionary-encoded string column (`=`, `<>`, `IN`) now
  compares each dictionary entry once and selects rows by code, whether or not the file has a page index.
- **`LIKE '%text%'` is faster.** The substring search's tail now runs in vectors too. With the replay above, ClickBench
  Q20 went from 343 to 252 ms in the release benchmark (hot).
- **zpq builds with any Zig 0.17.x patch release,** not only 0.17.0, so 0.17.1 can be adopted when it ships.
- **The Lambda fan-out coordinator makes no call before its workers start, and invokes on a kept connection.** Each
  worker now prepares the aggregate itself and answers its share with a fingerprint of its inputs' schema and a digest
  of its plan, through a new worker operation, `partial_aggregate` (docs/lambda_requests.md). The coordinator
  (`tools/serverless/fanout.py`) merges only when every worker agrees on both, and refuses the query naming the inputs
  that differ; it no longer asks for capabilities or reads any footer first. Row-group ranges can be fractions of an
  input that each worker resolves against its own footer (`[start, end, of]`), so row-group counts a caller supplies
  only balance the work: an incorrect count no longer fails the query or loses rows. The coordinator signs each invoke
  itself and reuses the connection, and it no longer asks Lambda for the log tail after the worker returns; at 128
  workers that tail, and boto3's time under the GIL, were the whole gap past the slowest worker. A warm coordinator
  Lambda also keeps its Lambda client, and so its connections, across queries, where it used to build a new one per
  query, and reuses its thread pool. Inputs given as `*` patterns keep the previous protocol, which caches the
  capability answer for a published worker version. This changes the worker binary: a 0.5.1 or older worker refuses
  the new requests, and the coordinator says so.
- **Nullable columns decode faster.** For a nullable column that isn't nested, zpq now decodes the definition levels
  straight into a validity bitmap and places the values from it (an AVX2 lookup table in the default x86_64 build,
  a NEON table lookup on aarch64, and a portable word-at-a-time kernel in `-compat` and the x86_64 Lambda), where it
  used to expand one 32-bit level per value. Pages without nulls take the same path as before, and the Arrow C
  stream export of nullable columns uses the same bitmap.
- **Smaller definition levels in written files.** zpq wrote the few values left over before a run as one-value runs;
  it now packs them, so a re-encoded nullable file's definition levels are smaller. Written bytes change; the values
  don't.
- **zpq sizes its work from the real caches on macOS.** It found no cache sizes on a Mac before (it read them only
  from Linux sysfs), so cache-sized strategies fell back to guesses. It now asks `sysctl`, taking the smallest
  per-worker share across Apple Silicon's core types, reads the cache line from the CPU on aarch64 Linux, and uses a
  per-architecture default wherever a size can't be found. Linux is unchanged.
- **`EXPLAIN` no longer calls local files "remote input" off Linux.**
- **The Mac archives run on macOS 11.0 and later.** They used to declare the build runner's macOS 15.0.
- **`REGEXP_REPLACE` and selective `HAVING` are faster.** Anchored patterns made of literals, optional literals, one
  character-class run and a final `.*$` (the URL-host shape) now compile to a linear matcher instead of the general
  regex engine; other patterns run as before. A GROUP BY with a selective `HAVING` now drops the failing groups
  before building their rows, where it used to build every group's row first. In the release benchmark, ClickBench
  Q28 went from 2.85 to 1.98 s hot and from 3.05 to 2.15 s cold against 0.5.1 (DuckDB 2.0.0: 4.72 s hot; Polars
  2.0.0: 4.32 s).
- **Grouped `COUNT(DISTINCT)` is faster.** When the group key and the distinct argument are both integers, zpq now
  folds (group, value) pairs as compact records, admitted only when each batch's values fit and checked as they
  arrive, and drops exact repeats before scattering them. A `COUNT(DISTINCT)` with `SUM`/`COUNT`/`AVG` beside it and
  a `LIMIT` now takes the same path. These folds size their workers from the CPU's cache-sharing topology. In the
  release benchmark, a skewed `GROUP BY k` with `count(DISTINCT x)` (the study's zipf11 and nullszipf `q09_grp_cd`)
  went from 302–304 to 222–230 ms hot against 0.5.1.
- **Exact DECIMAL `SUM` and `AVG` are faster.** zpq now decodes their columns a cache-sized tile at a time, reads
  dictionary codes where it can, and sums each tile in 64-bit integers when a bound computed from the values it read
  proves that can't overflow; any tile without that proof takes the full-width path as before, so answers and
  overflow errors are unchanged. Filters also run a tile at a time. With the filter change below, PDS-H Q1 on the
  60 M-row DECIMAL lineitem (SF10) went from 175 to 75 ms hot and from 198 to 110 ms cold in the release benchmark,
  and Q6 from 82 to 44 ms hot; DOUBLE columns are unchanged.
- **Top-k over long string keys is faster.** `GROUP BY k ORDER BY count(*)` (or a `SUM`/`MAX` of a column) `LIMIT n`
  over a long, mostly PLAIN string key now ranks its groups in the shared string table that full `GROUP BY` already
  uses, instead of a separate cut; dictionary-coded keys and selective filters keep their existing plans. Under a
  filter, it decodes the keys in windows sized from their width, so the surviving keys stay in cache. A single ordered
  `BIGINT` key with `SUM`/`AVG`/`MIN`/`MAX` beside the count now takes the packed top-k path. In the release
  benchmark, top-count queries over 1 M distinct URL-like keys (the study's lstr1m `q01_topc`, `q04_topc_pay`,
  `q14_topsum`) went from 796, 967 and 891 ms to 513, 658 and 684 ms hot against 0.5.1, and the ordered-key case
  (sorted10m `q04_topc_pay`) from 272 to 198 ms; ClickBench is unchanged.
- **Filtered DECIMAL sums are faster, and a corrupt page in rows the filter rejected no longer depends on the decode
  path.** Every decode path (whole row group, sliced, tiled, row subgroups) now evaluates a filter's AND conditions
  through one plan: a later condition is tested only on rows the earlier ones kept, reading dictionary codes where it
  can, and a page none of whose rows survive is never opened on any path. Dictionary codes now stream straight into
  exact DECIMAL sums, and a sliced row group keeps its scratch memory for the next one.
- **Writing selected columns of a file that isn't cached is faster.** A write that copies column chunks unchanged used
  to read an uncached input one page fault at a time on one thread. Writes now plan their reads the way queries do:
  an uncached input is read in parallel, and a cached one stays memory-mapped. The copy also builds its Bloom
  filters on worker threads. Output bytes don't change. In the release benchmark, copying three columns of a 175 MB
  file went from 82 to 29 ms uncached and from 48 to 26 ms cached, and four columns of TPC-H SF1 lineitem from 98 to
  34 ms uncached. Under a
  tight `--max-memory`, a write whose row groups would not fit its workers' share reads through the mapping, and
  one the parallel reader runs out of memory on is run again mapped, so a write's result never depends on whether
  its input was cached.
- **Re-encoding writes reuse their scratch memory.** A write that re-encodes rows (a filter, a projection that
  can't copy chunks, or a codec change) now keeps each worker's encode scratch between jobs, still charged to
  `--max-memory`, instead of mapping fresh pages for every job, so page faults drop. Output bytes don't change.
- **Re-encoding writes share the CPU between reading and encoding.** Their producers and encoders now take turns from
  one budget of independent cores, so neither side starves the other. Output bytes don't change. Turns are capped by
  the independent cores the process may run on and by its cgroup CPU quota, for an explicit `-j` too, and a `-j 1`
  re-encode stays inside `--max-memory`.
- **Uncached scans read ahead of their workers.** When a query reads a file that isn't in the page cache through
  its memory mapping, zpq now asks the kernel for each worker's next planned chunks just before they are needed,
  within a window bounded by `--max-memory` and one device queue. For a column behind a filter, it asks only for the
  pages the filter keeps. Cached files are left alone.
- **Uncached reads under a small `--max-memory` keep their speed.** The local reader now sizes its read window from
  what the memory budget has free when it starts, not from the whole budget, so a small budget no longer slows an
  uncached scan down. A query whose other work already holds most of the budget now reads
  its input when uncached instead of refusing, so it answers the same with the file cached or not.
- **Grouped `COUNT(DISTINCT)` is faster again.** Grouping on the distinct pairs now uses a partition count sized to
  each worker's share of L2, instead of one sized from the input's row count. A `COUNT(DISTINCT)` beside a count cut
  (`ORDER BY count(*) DESC LIMIT n`) now runs its distinct pass on per-group sets merged in parallel when one group the
  cut keeps holds more than a worker's share of their rows, keeps the grouped bitmap when the pass qualifies for it,
  and reads ahead the dictionaries it plans from. With the grouped `COUNT(DISTINCT)` change above, ClickBench Q08
  went from 354 to 215 ms hot and from 384 to 234 ms cold in the release benchmark, and Q09 from 440 to 370 ms cold
  (flat hot); other `COUNT(DISTINCT)` queries are unchanged.

## 0.5.1 (2026-10-31)

0.5.1 brings Arrow to libzpq: answers come back as Arrow C Data streams, with typed columns, exact DECIMALs and no
JSON in between, and a Spark DataSource V2 uses them to run Parquet scans and partial aggregates inside zpq. Files
zpq writes now default to Parquet's version 2 encodings, with `--parquet-version v1` for older readers.
`--max-memory` now counts the memory that aggregation, DISTINCT and strings actually use. Six kinds of query are
faster, the largest source files are split into small modules, and two bugs are fixed.

### What to do

- **Written Parquet files change bytes.** `zpq query -o` now writes `--parquet-version v2` by default: the DELTA
  encodings where they fit and RLE_DICTIONARY, with a version 2 footer. The values and their order are unchanged,
  and DuckDB, PyArrow and Polars read every v1 and v2 output the same way. A pipeline whose readers only understand
  version 1 files adds `--parquet-version v1` (PLAIN / PLAIN_DICTIONARY and a version 1 footer). Row groups and
  pages copied untouched from the input keep their own encodings either way.
- **`--max-memory` budgets are tighter.** A budget now covers aggregation state, DISTINCT sets and string arenas, so
  a query that fit under a small budget in 0.5.0 by not counting them may now refuse, with exit 1 and a message. Give
  it a larger budget, or leave `--max-memory` unset.

- **`make_date(x)` is a DATE wherever it leaves**, as `min`/`max(make_date(col))` already was: Arrow `date32`,
  Parquet `-o` INT32 DATE, and CSV ISO text (`2024-01-02` where it printed `19724`). JSON still prints the stored
  days.

Nothing else changes for scripts: `zpq query` prints the same rows, types and errors as 0.5.0 (every row output on
the benchmark matrix is byte-identical), and libzpq's existing functions and status codes keep their meanings.

### Highlights

- **Arrow C Data results from libzpq (experimental).** `zpq_run_arrow()` returns an answer as an
  [Arrow C stream](https://arrow.apache.org/docs/format/CStreamInterface.html) instead of JSON: the same SQL or
  structured requests, the same projection, filters, ordering, limits and aggregates, with typed columns. DECIMAL up
  to 38 digits is `decimal128` and exact; DATE, TIMESTAMP, TIME, booleans, strings and binary map to their Arrow
  types; nested types and DECIMALs wider than 38 digits are refused with an explicit error. Batches are owned by
  the caller and may outlive the stream and the context. `max_result_bytes` caps the exported buffers. It is an
  additive symbol in `LIBZPQ_1`, and neither Arrow C++ nor Arrow Java is linked into libzpq. With PyArrow
  installed, `python/zpq_arrow.py` reads the stream as a `RecordBatchReader`; the reader speaks the Arrow
  PyCapsule stream protocol, so `duckdb.register("t", reader)`, DataFusion and `pl.DataFrame(reader)` take it
  directly. A computed string (`regexp_replace`, `||`, CASE, coalesce, a text cast) is `utf8` as a GROUP BY key or
  `min`/`max` too, not only as a row. The full contract and type table are in `docs/libzpq.md`.
- **Aggregate `-o` writes a computed string as STRING.** A GROUP BY key or `min`/`max` that the query computes
  (`regexp_replace`, `||`, CASE, coalesce, a text cast) was written as unannotated bytes, which DuckDB reads as BLOB
  and PyArrow and Polars as binary; it is now STRING (UTF8), as the same expression written as a row already was. A
  key or `min`/`max` of a column keeps that column's type.
- **`CAST(s AS VARCHAR)`** (also `TEXT`, `STRING` and `VARCHAR(n)`) of a string. A cast of a number or date to text
  is refused (`type mismatch in expression`); a cast to another type is still `unknown scalar function`.
- **A Spark DataSource V2 (experimental).** `spark.read.format("zpq")`, in `integrations/spark/`, runs Parquet
  scans, filter and column pushdown, and partial `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` and `GROUP BY` aggregates in
  libzpq through Java's Foreign Function & Memory API, and takes rows back as Arrow batches (`rowMode=arrow`, the
  default). Column names and paths are escaped in the SQL it builds. Its correctness suite runs 15 queries (13
  ClickBench queries, plus exact DATE and DECIMAL ones) through both `spark.read.parquet` and the zpq source and
  compares every cell. It needs Java 22 or later and Spark 4 (tested with Spark 4.2.1 and Arrow Java 19.0.0).
- **`--parquet-version v1|v2`**, v2 by default (see What to do). JSON requests to libzpq and the Lambda take
  `"parquet_version": "v1"` or `"v2"`. Writes are as fast as 0.5.0's on the benchmark machine.

### Performance

Measured against 0.5.0 on the same Zen 5 desktop as 0.5.0's benchmarks, a fresh process for every query:

- **Queries that print rows use every core.** 0.5.0 decoded, filtered and printed row output on one thread. Row
  groups now decode, filter and format in parallel and print in input order, so the bytes are the same at every `-j`.
  On ClickBench, `SELECT SearchPhrase, URL … WHERE URL LIKE '%google%'` went from 4.0 s to 0.68 s (−83%), and a
  2.1 GB `WHERE SearchPhrase <> ''` from 8.8 s to 1.3 s (−86%). It covers NDJSON, JSON, CSV, libzpq JSON and Arrow
  results. Without `--max-memory` each worker keeps its decode buffers, so peak memory on that LIKE query roughly
  doubles (2.9 to 5.9 GiB, including the mapped file); with a budget, the workers share half of it.
- **ClickBench q9** (the top 10 regions by count, each with `COUNT(DISTINCT UserID)`) ranks the regions by count
  first, then counts distinct users for the 10 winners only: 18.6% faster cold, 27.5% faster hot.
- **High-cardinality integer `GROUP BY … SUM` top-k** pre-aggregates each worker's rows into radix partitions before
  the merge: 32–40% faster on the study's zipf11 and nullszipf q14.
- **ClickBench q39 and its neighbours** split large row groups into subgroups that several workers read ahead in
  parallel: q39 is 48% faster cold and 62% faster hot, and q36 and q37 gained 43–52% in a smaller run. Small or
  highly filtered work stays in one piece, so q38 is unchanged.
- **Grouped integer `COUNT(DISTINCT)`** uses exact, bounded bitmaps when the groups and values are known from the
  input's dictionaries: 6.5–7.3× faster on the study's grouped DISTINCT cells (card10 and card1k q09).
- **Scalar `COUNT(DISTINCT)` over strings** works on dictionary codes and compares only the distinct strings:
  ClickBench q5 (`COUNT(DISTINCT SearchPhrase)`) is 17–20% faster.
- **Top-k by `COUNT` over sorted integer keys** streams each worker's runs instead of building a full group table:
  2.3–2.5× faster on the study's sorted10m q01.

Across all 464 benchmark queries, hot-fresh, 0.5.1 is 1.6% faster than 0.5.0 by geometric mean (measured on the
release candidate; the 48 queries its last fixes could touch were re-timed on the release build). Against the other
engines, hot-fresh, zpq is faster than DuckDB 2.0.0 on 446 of the 464 queries and faster than Polars 2.1.0 on 456
of the 461 it answered correctly (its answers to 3 were incorrect), and it is never more than 1.5× behind the faster
of the two. Every answer is unchanged: the same rows in the same
order at every `-j` and memory budget.

### Memory: `--max-memory`

`--max-memory` now charges aggregation state, DISTINCT sets (including the capacity of their string arenas) and
string storage against the budget, where 0.5.0 left them out. In the accounting work's test, a query with a 256 MiB
budget that peaked at 574 MiB now peaks at about 284 MiB, or refuses cleanly. It is still a working budget, not a
hard cap: the binary, thread stacks and mapped input pages sit outside it, so for a hard ceiling run zpq under a
cgroup `memory.max` or `ulimit -v`. Honouring a budget costs time: queries with an explicit budget are 5.7–8% slower
on the benchmark cells, and queries without `--max-memory` are as fast as before or faster.

### Fixed

- **A grouped `COUNT(DISTINCT)` could answer one row for many groups.** For a structured request (libzpq, the
  Lambda or the fan-out coordinator), the planner decided "is this grouped, is it filtered" from SQL text, which
  structured requests do not have. One case built a
  single-row answer for a query with 40,000 groups. The planner now reads these from the bound query plan. SQL
  through the CLI was not affected.
- When an allocation was refused while zpq built an answer's typed columns (by `--max-memory` or by the system),
  the clean-up after the refusal could free memory the column did not own. Each column is now valid before it is
  published, so the query refuses cleanly.

### Tests and release tooling

- Flaky tests fixed: the benchmark tool's deadline test (now 20 of 20 under load, from 3 failures in 15), the
  multipart-upload tests' race with the fake server's clock (50 of 50 under load), and the allocation-failure
  sweep's four-worker determinism check (20 consecutive green sweeps).
- An opt-in allocation-failure sweep (`ZPQ_OOM_SWEEP=1`) runs representative library queries with an allocator that
  fails on a schedule, and checks every refusal's clean-up and every answer against stable results.
- The release workflow resolves its checkers from the invocation directory and names a failed spawn, gives macOS
  runs GNU `timeout`, exercises the Intel macOS archive on a native runner, has a configurable build timeout, and
  can rehearse a release without publishing it.
- The two failures in 0.5.0's release matrix are fixed: the `units-core` fixture crash on one Linux test machine,
  and the OS-contract checks on Python 3.14.

### Internal

- The four largest source files are split into directories of small modules: `src/core/scan/` (from 26,800 lines),
  `src/engine/` (13,900), `src/core/consumer/` (11,800) and `src/core/expr/aggregate/` (8,300); each old file is now
  a root of 85–240 lines. No behaviour changes.

### Known

Three small queries are slower than in 0.5.0, each by under 3 ms (fastest of five runs each); they are kept for
0.5.2:

- the study's sorted100k q03, cold: about +10% (21.8 → 24.1 ms);
- the study's clust100k q05, hot: about +9% (6.8 → 7.5 ms);
- PDS-H SF1 (publisher) q1, hot: about +6% (26.7 → 28.4 ms).

## 0.5.0 (2026-10-28)

**Read "What to do" first if you script zpq or rely on its answers.** 0.5.0 changes what `zpq query` prints, fixes
answers that 0.4.1 got incorrect without an error, and turns `--max-memory` into a real ceiling. It adds a C library
(libzpq) with a Python binding, `zpq inspect`, a much larger SQL surface, Bloom filters, profiling, and Homebrew,
shell-completion and man-page packaging.

Parquet answers to an aggregate or GROUP BY are written like any other zpq output: row groups of 131,072 rows and
pages of 20,000 rows. A large answer file therefore has different bytes than in earlier releases, with the same
values in the same order, and its bytes still never depend on `-j` or the memory budget.

Top-count and top-sum GROUP BY queries over string and integer keys run on new, faster exact paths, with or without
`--unordered`. Their answers do not change: NULL groups, full key bytes and first-appearance ties are kept, and the
output is the same at every `-j`, memory budget and cache size.

### What to do

1. **Scripts that parse `zpq query` output must change.** Every query now prints its answer as NDJSON rows on stdout,
   and nothing else. The `{"ok":true,...,"agg":...}` summary that 0.4.1 printed is gone from stdout; take the rows
   instead, or add `--summary=json` to get a typed summary line on **stderr**. `docs/output-format.md` (shipped in
   the release archive) is the contract for the shapes and for how each type prints.
2. **BREAKING: `avg(x)` is now a plain number, in every format.** 0.4.1 answered it as a `{"sum":..,"count":..}`
   object in JSON (a DECIMAL one with an `"avg"` field too) and as `<name>__sum` / `<name>__count` columns in CSV and
   Parquet; the Lambda, libzpq and Python answers carried the same object. It is now one value, NULL over no values:
   - a DOUBLE for integer and floating `x`, the sum divided once by the count;
   - for DECIMAL(p, s), DECIMAL(q, s + q - p) with q = min(38, p + 4): the exact mean rounded half away from zero,
     with up to four more fractional digits and never fewer integer digits (DECIMAL(15,2) gives DECIMAL(19,6),
     DECIMAL(36,35) gives DECIMAL(38,37), and p = 38 keeps the input type, as Trino does). It never overflows.

   If you merge averages across files or Lambda fan-out, ask for **`avg_state(x)`** instead: it answers exactly what
   `avg(x)` answered in 0.4.1 (minus the DECIMAL `"avg"` field), and `sum(<name>__sum) / sum(<name>__count)` over its
   per-file results is the exact overall average. A query that keeps `avg(x)` and parses `__sum` / `__count` or the
   object breaks.
3. **If you read zpq's CSV, check dates and empty strings.** `--format csv` works as in 0.4.1, but DATE, TIME and
   TIMESTAMP now print as ISO text (0.4.1 printed integers), and an empty string prints as `""` so it differs from
   NULL (0.4.1 printed both as an empty field). Aggregate and GROUP BY answers can now be CSV too.
4. **Re-run the queries listed under "Answers that changed"** if you relied on their 0.4.1 results: DECIMAL sums and
   filters, UUID filters, `NOT IN` lists containing `NULL`, `LIKE NULL` and `LIKE` with `_`, `coalesce`, integer
   arithmetic near the 64-bit limit, INT96 timestamps, float filters and min/max over columns that hold NaN, BOOLEAN
   GROUP BY keys, and any Parquet
   file 0.4.1 **rewrote** from a fixed-width binary (UUID), FLOAT16 or BYTE_ARRAY DECIMAL column, or from inputs with
   different DECIMAL scales.
5. **Check `--max-memory` values you pass.** It used to bound GROUP BY entries only; it now bounds everything an
   aggregate or a write holds. A query that answered at a given value can now refuse instead, with
   `the query needs more memory than --max-memory allows` (exit 1). Raise the value, or leave it unset.
6. **Expect GROUP BY rows in a different order.** Groups now come in the order they first appear in the input, at
   every `-j`; 0.4.1 sorted them by their serialized key bytes. Add `ORDER BY` if you need an order.
7. **Invalid queries exit 2, not 1.** Read, decode and write failures stay 1; a closed stdout pipe is 141. An
   aggregate or a GROUP BY key over a list's elements (a repeated leaf) is now refused while planning, exit 2, with a
   sentence naming the column (`aggregate argument column `l.list.element` is repeated`), as a filter on one already
   was.
8. **BREAKING for summary readers: `rows_kept` is gone.** It meant rows in the row groups read for an aggregate, but
   rows written for a write, so a filtered aggregate reported every row of the row groups it read as kept. The
   `--summary=json` line, and the Lambda's and libzpq's responses, now carry `rows_in` (every input row),
   `rows_scanned` (rows in the row groups read) and `rows_matched` (rows the filter kept: what an aggregate folds, a
   write writes, a row output prints before ORDER BY and LIMIT), beside `rows` (rows in the answer). The Lambda write
   response's `rows_kept` is `rows_matched`. A row output's `rows_in` now counts every input row, not just the row
   groups reached before a LIMIT.
9. **BREAKING for summary readers: `phase` is now `wall_ms` and `worker_ms`.** `wall_ms` holds wall-clock phases
   (`open`, `parse`, `scan`, `footer`; a Lambda write adds `mp_await`, `mp_complete`), which run one after another.
   `worker_ms` holds each scan step summed over every worker (`decode`, `filter`, `fold` for aggregates, `encode` for
   writes, `sink`), so with N workers one can reach N times `wall_ms.scan`. `wall_ms.scan` is now measured for
   writes and row output too. The field names lost their `_ms` suffix inside the objects. `docs/output-format.md` defines every field.
10. **Expect a different layout in files zpq re-encodes** (any filter, `--select` or computed column). Output row
    groups no longer follow the input's: they hold up to 131,072 rows or 64 MiB of uncompressed values
    (`--row-group-size`, `--row-group-bytes`), so a selective filter over many small row groups writes a few large
    ones. Chunks are split into data pages of at most 1 MiB or 20,000 rows, with a page index. The bytes written depend
    only on the input and the options, never on `-j` or the machine's memory; an explicit `--max-memory` caps row
    groups at a sixteenth of it. Plain copies keep their input's row groups.
11. **On an older x86-64 CPU, take the `-compat` archive.** The default Linux x86_64 archive (and the `.deb`, `.rpm`
    and Homebrew packages built from it) targets x86-64-v3, which needs AVX2. On a CPU without one of its features it
    prints `zpq: this CPU lacks <feature>, which this x86-64-v3 build needs; use the x86_64-linux-musl-compat
    archive, which runs on any x86-64` and exits 3 before doing any work.

### Highlights

- **Answers on stdout, ready for Unix tools.** NDJSON rows by default for every query kind, `--format json` for an
  array, CSV, Parquet to a file or to stdout. Local outputs are published atomically.
- **Exact by default.** DECIMAL computes in scaled 128-bit integers, integer arithmetic fails instead of wrapping, and
  every aggregate (float sums included) gives the same bits at every `-j` and on every run. Floats compare in one
  total order on every path, filters and pruning included, so NaN rows are never dropped. From Python, DECIMAL values
  arrive as `decimal.Decimal`.
- **A memory ceiling that holds.** `--max-memory` is one budget per query that tables, decoding, read-ahead, Top-N, the
  merge, the answer and write buffers all draw from; a query that does not fit is retried on narrower paths and
  otherwise refused, never killed.
- **Faster GROUP BY**, from compact group state, cached group lookups, private partition runs for high-cardinality
  keys, one shared table for long string keys, and parallel finishes.
- **Filters that decode less**: an AND runs its cheapest conditions first, and a later condition's column is decoded
  only where the earlier ones kept rows.
- **libzpq**: the engine as a C library with a Python binding (`python/zpq.py`) and an HTTP service. SQL through it is
  EXPERIMENTAL.
- **All 43 ClickBench queries run**, with `make_date`, `epoch_ms`, `date_trunc`, `date_part`/`EXTRACT` and
  `regexp_replace`.
- **SQL**: `ORDER BY`, `LIMIT`/`OFFSET`, `HAVING`, `count(DISTINCT ...)`, `CASE`, `strlen`, GROUP BY by expression,
  position or alias, BOOLEAN columns as predicates, and parenthesized filters with `NOT`.
- **`zpq inspect`** reports footer metadata without decoding data pages.
- **Lossless JSON** for binary, UUID, INTERVAL, BSON and GEOMETRY values, and typed BOOLEAN answers.
- **Bloom filters** read, written and used to prune `=` and `IN`.
- **Profiling** with `--profile` (a Perfetto trace) and `--profile-summary`.

### Platforms

- CLI release builds: Linux x86_64 and arm64 (static musl), macOS arm64 and x86_64 (macOS 15 or later).
- Linux x86_64 builds target x86-64-v3 (AVX2); the -compat archive runs on any x86-64. On a CPU without a v3
  feature the default build names it and the compat archive, and exits 3, instead of dying with SIGILL.
- Lambda: `zpq-lambda` for `provided.al2023`, arm64 and x86_64. The Lambda build has no SQL; a SQL request answers
  `SqlNotCompiledIn`.
- libzpq: Linux x86_64 and arm64 (glibc 2.28 or later, or musl) and macOS arm64 and x86_64; the macOS libraries are
  cross-built and not run. Windows is not built.
- snappy's NEON paths are enabled on arm64.
- Release binaries are stripped, which makes them much smaller, and they carry no paths from the machine that built
  them. A build is reproducible: the same commit and flags give the same bytes, whatever directory they were built
  in. The Lambda zip is written the same way every time.
  - The x86_64 Linux CLI is 8.1 MB.
  - The Lambda bootstraps are 6.0 MB (arm64) and 7.3 MB (x86_64), against 44.8 and 47.2 MB unstripped.
  - Local builds keep their symbols unless built with `-Dstrip=true`.
- macOS: the macOS build carries no Linux-only system calls, and its fetch workers wait through libSystem.
- Building from source requires Zig 0.17.0 exactly.

### Known limits

- **`--max-memory` can be exceeded in high-cardinality GROUP BY and `count(DISTINCT)`.** Hash-table growth and buffer
  replacement there can go past the budget by up to about 2x near the limit. The answer stays exact, or the query
  refuses cleanly. For a hard ceiling, run zpq under a cgroup `memory.max` or `ulimit -v`. A fix is planned for 0.5.1.
- **Near a `--max-memory` limit with several workers, the same query can answer or refuse.** Whether it answers or
  refuses with `ExceededMemoryBudget` can depend on how row groups land on workers. It is never an incorrect answer.
- **SQL shapes still refused:**
  - `coalesce` over BOOLEAN columns (`type mismatch in expression`, exit 1, after a CSV header);
  - `TRUE`/`FALSE` literals inside expressions, and comparisons as values (`SELECT x > 5`);
  - a quoted alias used as a GROUP BY key;
  - a fractional literal against an integer column (`x > 1.5`).
- A DOUBLE that holds an integral value prints without a fraction (`1`), so a JSON reader may take it as an integer.
- JSON prints DATE, TIME and TIMESTAMP (INT96 included) as their stored integers (days, or the column's unit since
  midnight or the epoch; INT96 as nanoseconds), where CSV prints ISO text.
- **`--max-memory` does not yet cover** the following:
  - grouped string `min`/`max` winners inside group tables;
  - the candidate and count structures of top-N GROUP BY plans;
  - the S3 fetch window, which has its own share of the budget;
  - the plain row-printing path;
  - the row-to-column copy of an ordered GROUP BY answer written to Parquet;
  - the recompressing byte copy.

  Fixed-width group tables are charged a little below what they hold at their peak, so a few large GROUP BYs answer
  slightly over the budget. libzpq leaves its host's C heap settings alone, so freed blocks can stay resident in a
  libzpq host.
- A high-cardinality GROUP BY just inside a cgroup's default budget can take many times longer than with headroom.
  It retries narrower paths before the one that fits.
- A filtered or limited Parquet write refuses nested leaves and INT96 (`INT96 re-encoding is not supported yet`); a
  plain copy keeps both.

### Performance

**How these were measured.** zpq 0.5.0 (build 8323391; on Linux x86_64 the shipped x86-64-v3 musl
binary) against DuckDB 2.0 and Polars 2.0. Every query starts a fresh process of each engine, in two lanes: cold, as a
user meets a file the first time (before each of 3 repetitions the input's pages are evicted from the page cache and
the eviction is verified), and hot-fresh (the input already in the page cache, in a new process). A case's time is the
median of its repetitions whose answer matched pinned truth and whose environment check passed. Times include process
start. An engine's error counts as a loss for that engine. Every cell is on the site's scorecard.

| | |
|---|---|
| Judging machine | AMD Ryzen 9 9950X (16 cores, 32 threads), dual-channel DDR5 |
| Also run on | an Intel Core i7-13700HX and an Intel Core i5-11500B, on subsets of the queries (indicative) |
| Engines | zpq 0.5.0 (build 83233913f190), DuckDB v2.0.0 (Cyanoptera) d54cbbe3df, Polars 2.0.0 |
| Cells | 464 per lane: ClickBench 43, synthetic 390, local reads 14, writes 8, votes 1, PDS-H 8 |

**On the judging machine:**

| Lane | Faster than DuckDB 2.0 | Faster than Polars 2.0 | Behind the faster rival | Behind by more than 1.2× | Geometric mean vs the faster rival |
|---|---|---|---|---|---|
| Cold | 94.4% | 98.9% | 5.6% | 0.9% | 0.564× |
| Hot-fresh | 95.0% | 98.5% | 5.4% | 1.3% | 0.484× |

- **ClickBench, 100M rows (one 14.8 GB file).**
  - zpq runs all 43 queries, with date literals compared with hits' unannotated integer day column,
    `extract`/`date_part`, `date_trunc`, `make_date`, `epoch_ms` and `regexp_replace`.
  - Cold, zpq is faster than both rivals on 35 of 43, at a geometric mean of 0.598× the faster rival's time.
- **26 synthetic datasets × 15 query shapes, 390 cases.** Cold, zpq is faster than both rivals on 374 of 390, at a
  geometric mean of 0.567×; 0 are more than 1.5× behind, the worst 1.41×.
- **Local reads** (TPC-H SF1 lineitem in snappy and zstd, and a 2.1M-row synthetic table): faster on 14 of 14,
  at a geometric mean of 0.342×.
- **Writes** (outputs to tmpfs for every engine): faster on 8 of 8, at a geometric mean of 0.527×.
- **DuckDB's votes test** (228M rows, local file): 94 ms, against 130 ms for the faster rival.
- **PDS-H Q1 and Q6** (SF1 to SF30): faster on 6 of 8, at a geometric mean of 0.771×.
- **Other machines** (cold, faster than DuckDB 2.0 / Polars 2.0): on an Intel Core i7-13700HX (457 of the 464
  queries), 423 of 457 / 448 of 455; on an Intel Core i5-11500B (150 of the 464 queries), 130 of 150 / 136 of 144.

Every query, and the machines above, are on the site's Numbers page (https://zpq.chicagobuss.dev/numbers.html); the
known limits are under "Known limits" above.

**Against zpq 0.4.1: writes and peak memory.** An earlier 0.5.0 build (from before the memory work) against the
released 0.4.1, on the same machine in the same session.
Each run was a fresh process, median of 3, with zstd level 3 output.
- Across eight rewrite jobs, 0.5.0 takes 0.33× 0.4.1's time (geometric mean). The range is 0.89× for a full zstd
  rewrite of the 2.1M-row table to 0.13× for a gzip-to-zstd rewrite of NYC taxi.
- Output sizes differ by at most 1.1%.
- At the default budget, peak memory is higher on 6 of the 8 jobs, because 0.5.0 encodes several row groups at once
  in its window (for example 176 → 571 MiB for that full rewrite). It is lower on 2 (1631 → 1155 MiB and
  1054 → 728 MiB).

**AWS Lambda, cold starts.**

How these were measured:
- **Builds:** zpq's final stripped Lambda builds against native builds of the other engines, in the same session on
  the same architecture.
- **Setup:** us-west-2, 3008 MB, default network quota.
- **Engines:** DataFusion 55.2.0 (Rust; 32 partitions, page index and pushdown off), Polars 2.0.0 (native) and DuckDB
  1.5.6 (native container image; 16 threads, file cache on).
- **Scenarios:** the same 11 as earlier runs, with answers checked against reference results. Six read a 174.8 MB
  synthetic file, four read TPC-H SF1 lineitem (207.1 MB), and one filters the Overture places file and writes the
  result to S3. The Overture outputs were read back with PyArrow and DuckDB.
- **Metric:** each cell is 5 forced cold starts (the function's configuration is changed before each round). The
  figure compared is the median Init + median Duration per call.

Results:
- **arm64 (Graviton):** zpq is faster than DataFusion in 11 of 11 scenarios, Polars in 10 of 11 and DuckDB in 11 of
  11. The loss is the full scan of the 174.8 MB file (B1): 777 ms against Polars' 729 ms.
- **x86_64:** zpq is faster than all three in 11 of 11 scenarios.
- **Init:** median 30.8 ms on arm64 and 40.3 ms on x86_64, which includes the S3 pre-connect. DataFusion's Init is
  149.8 ms, Polars' 74.5 ms and DuckDB's 218.7 ms on arm64.
- **B1, the trade-off:** zpq holds a bounded window there: on arm64 777 ms at a 114 MB peak, on x86_64 771 ms at
  129 MB.

On an earlier 0.5.0 build, Bloom-filter point lookups on Lambda were 2.2–4.6× faster than zpq 0.4.0.

What changed underneath:

- Aggregates run over dictionary codes where they can; `IN` lists bind once to a set suited to their values; filters
  compare 64 rows at a time.
- A rule-based planner picks among grouping strategies from footer and dictionary facts only, and `--explain` shows
  the facts, the candidates and the rule that decided. The strategies are plain tables, shared partitions, exact count
  cuts for `ORDER BY count(*) DESC LIMIT n`, and a dense fold over a dictionary domain. Every strategy is exact.
- GROUP BY removes integer expression keys fixed by retained bare keys when schema ranges prove every operation
  fault-free, reconstructing their outputs per group. NULLs, output types and float reduction order are preserved;
  potentially faulting expressions keep per-row evaluation. See [dependent group keys](docs/dependent-group-keys.md).
- GROUP BY state is stored at the width each reduction needs, and group lookups cache their hashes. A count over
  long, near-unique composite keys can move each worker's groups to private partition runs, funded from the query's
  memory budget, instead of one shared table.
- Long string GROUP BY keys and scalar `count(DISTINCT)` share one query-wide string table: each key is hashed once
  and stored once.
- A top-N GROUP BY with a payload column appends groups to their owners in batches, and stores a group seen only once
  in a compact 24-byte record.
- A filtered GROUP BY that ranks by count and also sums or averages integer columns (ClickBench Q30) stays on the
  packed per-group records the count-only query uses, instead of falling back to a general group table. Keys without a
  complete dictionary, and several SUM or AVG columns at once, are now admitted.
- A top-level AND runs its conditions cheapest first (null and length tests and fixed-width compares, then string
  compares and `IN` lists, then anchored `LIKE`, then `LIKE '%x%'`); `--explain` lists them in the order they run. A
  later condition's column is decoded only at the rows the earlier ones kept, so a page none of them keeps is never
  decompressed.
- A filtered GROUP BY reads a dictionary-encoded key as codes whenever the grouping works on codes, or when, after the
  filter, codes for every row cost no more than the surviving rows' values would; otherwise it decodes only the
  survivors.
- A top-k by count over a composite key with a short string (ClickBench Q18's UserID, minute and SearchPhrase) counts
  its candidate groups exactly during the first pass instead of in a second full pass, and decides whether it still
  needs that count from every worker's merged counts. The answer is unchanged.
- An exact full GROUP BY over skewed integer keys sums into a per-worker exact partial table sized from the cache,
  maps its large merge arrays fresh with huge pages instead of clearing them on one thread, and folds the largest
  partitions first. The answer is unchanged.
- `ORDER BY ... LIMIT n` over plain rows ranks by its keys in parallel and reads only the winners' rows, skipping row
  groups that cannot win.
- Local reads on Linux read only the column chunks a query needs. When most of those ranges are already in the page
  cache, zpq maps the file. When they are cold and the largest row group fits the reader, it reads them with
  `O_DIRECT` io_uring, which leaves the page cache alone; if the file system refuses `O_DIRECT`, that file is read
  through the page cache instead. Otherwise it reads through the page cache with io_uring or `pread`. `--explain`
  names the choice, and `--profile-summary` reports what each file used.
- GZIP pages inflate with libdeflate; LZ4_RAW pages are written with liblz4; zstd's literal Huffman coding uses
  AVX-512 where the CPU has it, writing the same bytes.
- Writes filter first, then decode and encode one column at a time. They re-encode dictionary columns from their codes
  and recompress pages in parallel.

### Answers that changed: incorrect in 0.4.1, fixed in 0.5.0

Each of these returned an incorrect answer in 0.4.1 with exit 0 and no error. Where the "run" note says so, the 0.4.1
answer below was reproduced with the 0.4.1 binary.

| What was incorrect in 0.4.1 | Queries affected | What to do |
|---|---|---|
| DECIMAL `sum`/`avg`/`min`/`max` and DECIMAL arithmetic were computed in 64-bit floating point, so large sums could be off in the last digits (a TPC-H Q1 sum was a cent off at SF30). | Aggregates or `--select` arithmetic over DECIMAL columns | Re-run them. Results now print every digit of the scale (`3.00`, where 0.4.1 printed `3`). |
| A DECIMAL filter compared through a double, so values past about 15 significant digits matched their neighbours: `d = 9007199254740993` also matched `...992`. | Filters on DECIMAL columns with more than 15 digits | Re-run them. |
| A UUID literal never matched a UUID column: `u = '00010203-...'` returned no rows. | Filters on UUID columns | Re-run them. |
| `s NOT IN ('a', NULL)` in `--filter` compared with the text `'NULL'` and kept rows that SQL keeps none of. | `--filter` with `NULL` in an `IN` / `NOT IN` list (0.4.1's SQL refused it) | Re-run them. |
| `s LIKE NULL` in `--filter` matched rows holding the text `'NULL'`, and `s NOT LIKE NULL` every other non-NULL row; both now keep no row, as in SQL. | `--filter` with `LIKE NULL` | Re-run them. |
| A `--filter` string comparison whose right side was a column (`s = t`) compared with the text `t`. It is now refused (exit 2). | `--filter` comparing two columns | Compare columns in SQL `--select`/`CASE`, or filter on literals. |
| `LIKE` `_` matched one byte, not one character, so `'_'` missed `'é'`; and `%` facing a literal `%` in the value stopped matching (`'a%b' LIKE 'a%_b'` was false). | `LIKE` patterns with `_` over non-ASCII text, or over values containing `%` | Re-run them. |
| `coalesce(a, b)` gave 0 (or `""`) where both were NULL, so `count`, `min`, `avg` and GROUP BY saw a phantom value; and a UINT32 of 2^31 or more came out negative. | `coalesce` over nullable columns or UINT32 columns | Re-run them. |
| Integer `+ - * /` wrapped silently on overflow: `sum(a * 4)` with `a = 2^62` answered 4. It now fails with `integer overflow in *` (exit 1). | Integer arithmetic near the 64-bit limit | Cast to DECIMAL, or check the inputs' range. |
| Float `min`/`max` over a column of only NaN answered `Infinity`/`-Infinity`. | Float min/max | See also the NaN ordering change under "Behaviour changes". |
| `--trust-stats` float `min`/`max` of a chunk holding zero took its sign from the statistics: `min` of `[0.0, 5.0]` answered `-0`. | `--trust-stats` with float columns | Re-run them. |
| Float filters dropped NaN rows. `x > 5` and `x >= 5` left NaN out, though ORDER BY and `max` already put NaN above every number. `NOT (x < 5)` was rewritten to `x >= 5`, and so dropped NaN rows under either reading. `x = nan` matched nothing, and `IN (nan, ...)` ignored its NaN member. On files with no NaN counts, `x >= c` also skipped row groups whose max was below `c`, along with the NaN rows they held. | Filters and SQL `WHERE`/`FILTER`/`CASE WHEN` on float columns that hold NaN | Re-run them; see "Floats in filters" below. |
| A FLOAT literal past the 32-bit float range rounded to infinity: `f > 3.5e38` missed a stored `+inf`, and `f = 3.5e38` matched it. | Filters on FLOAT (32-bit) columns with very large literals | Re-run them. |
| A BOOLEAN GROUP BY key, and `min`/`max` of a BOOLEAN, printed `0`/`1` where rows print `false`/`true`. | GROUP BY or min/max over BOOLEAN columns, read as JSON | Compare with `true`/`false`. Parquet output was already BOOLEAN. |
| INT96 timestamps outside 1677-2262 wrapped into another instant: the 9999-12-31 sentinel read as a negative number. They now print the exact count of nanoseconds since the epoch. | INT96 columns with far-past or far-future values | Re-run them. |
| A legacy REPEATED field without a LIST or MAP annotation printed one row per stored value. Row output and filters now refuse it, naming the column (exit 2). | Row output from files with legacy repeated fields | Copies (`-o` without a filter) still keep them. |
| Binary values that are not UTF-8 printed with U+FFFD for each such byte, so distinct values printed alike (two different GROUP BY keys looked the same); UUIDs printed their raw bytes. See "JSON output". | Rows, GROUP BY keys and min/max of binary and UUID columns | Read the new forms. |
| Two inputs whose DECIMAL scales differed were read as one schema: rows and copies took the second file at the first file's scale (`1.00` became `0.0100`). Such inputs are now refused as a schema mismatch. | Multi-file row output and copies over files with different DECIMAL scales | Rewrite those copies; query such files separately. |
| A DECIMAL carrying only the logical annotation printed in rows without its scale (`1.25` as `125`). | Row output of such columns | Re-run them. |
| `count(col)` answered from statistics trusted a negative `null_count` in a corrupt footer and counted more rows than exist. | `count(col)` over files with corrupt statistics | None; such a count now decodes the column. |
| Statistics that contradict themselves were acted on. A row group whose min is above its max was skipped (`k = 130` found no row); a null count of every row beside min/max, or of none on a chunk with no min/max, answered `IS NULL`/`IS NOT NULL` from the footer; and aggregates skipped or misread pages of a page index with a page's min above its max or its page locations out of order. | Filters over files with corrupt statistics or page indexes | None; such statistics are now ignored and the data decoded. `--trust-stats` takes null counts the bounds fail to back at their word, never impossible claims. |
| **Rewritten files:** a fixed-width binary column (UUID, `fixed_size_binary`) re-encoded with a dictionary got a 4-byte length before each entry, so other readers returned incorrect values with no error. | Files 0.4.1 wrote with a filter, `--select` or `--codec` from inputs with such columns | **Rewrite those files with 0.5.0** from their sources. |
| **Rewritten files:** a BYTE_ARRAY DECIMAL column was re-encoded as DOUBLE, losing exactness and changing the schema. It is now written as a DECIMAL (FIXED_LEN_BYTE_ARRAY). | Files 0.4.1 rewrote from BYTE_ARRAY DECIMAL inputs | Rewrite them with 0.5.0. |
| **Rewritten files:** when the first input of a multi-file filtered write had no row groups, a LIST column was re-encoded without its repetition levels, and a FLOAT16 column was copied under a DOUBLE footer, both with exit 0. Other readers cannot read those files. | Multi-file writes whose first file is empty | Rewrite those files. |
| **Rewritten files:** float statistics wrote NaN as min and max when a chunk's first value was NaN, so readers could never prune the chunk; `total_byte_size` held the compressed size. | Files 0.4.1 wrote from float columns with NaN | Answers were not affected; rewrite to restore pruning. |
| **Rewritten files:** GEOMETRY, GEOGRAPHY and other annotations 0.4.1 did not interpret were written as a Null logical type, even in a plain copy. They are now kept. | Copies of geospatial or other annotated files | Rewrite them with 0.5.0. |
| **Encrypted Parquet** with a plaintext footer was copied with exit 0 into a file no key could decrypt. Every path now refuses encrypted input, naming the file (exit 1). | Copies of encrypted files | zpq does not decrypt. |
| A corrupted GZIP page whose deflate stream still decoded to the right length was accepted: the gzip member's CRC-32 and length were never checked. | GZIP-compressed inputs | None; a corrupted page is now an error. |

Fixed during the 0.5.0 cycle and never released, so not listed: `c IS NOT NULL AND (c = 2 OR b = 1)` dropping rows
(0.4.1 refused that shape), several grouped-aggregate paths over dictionary codes that are new in 0.5.0, a UINT64
min/max lost to a compiler miscompile in optimized builds, aliased columns re-typed on write (0.4.1 refused those
writes), and a float `sum` over no rows answering 0 instead of NULL on the dictionary-code path.

### Behaviour changes

**Contracts**
- Statistics from writer versions with known statistics bugs (parquet-cpp and parquet-mr releases, including pre-1.8
  parquet-mr binary statistics and CDH backports) are not used for pruning or metadata answers, even under
  `--trust-stats`. A copy or recompression strips those statistics from the footer, page index and page headers. See
  [writer statistics](docs/writer-statistics.md).
- A query validates the data its answer depends on. Corruption in columns it does not read, or in pages a filter
  proves it does not need, may go unreported; which pages are skipped depends only on the input and the query, never
  on `-j` or the memory budget, and skipped pages' headers are still checked. Statistics are checked for consistency,
  not against the values: consistent but false bounds can change the default answer, and `--scan-all` ignores them.
- A decode failure is reported the same way at every `-j` and memory budget: the first failure in input, row-group,
  row and column order. Checking for that costs nothing on valid input, and the extra decoding it needs is charged to
  the query's memory budget; if the budget cannot cover it, the earliest failure confirmed is reported.

**Errors**
- A page or column chunk that fails to decode names where, on every query kind and at every `-j`:
  `cannot decode input file data/b.parquet` / `row group 0, column `z`, page 1:` / `the page's encoded data is
  invalid (UnexpectedPage)`. The error's name stays last and is still the
  `code` of `--summary=json`'s error line. Pages count from 0 in the column chunk, a dictionary page included.

**Output**
- Every query prints only its answer: NDJSON rows on stdout, one object per line, scalar aggregates as one row.
  - The summary is opt-in with `--summary=json`, on stderr. That flag also types errors (`{"type":"error",...}`) and
    JSON profiles. Row output and writes report `row_groups_pruned` there too, as aggregates do.
  - `jsonl` remains an alias of `ndjson`.
  - `--format json` prints an array.
  - `--format parquet` writes Parquet to stdout and refuses a terminal.
- `--format csv` is RFC 4180 with a header row, now for aggregate and GROUP BY answers too (0.4.1 refused `--format`
  with `--aggregate`).
  - NULL is an empty unquoted field and the empty string is `""`.
  - BOOLEAN prints `true`/`false`, and DECIMAL every digit of its scale.
  - DATE, TIME and TIMESTAMP (INT96 included) print as ISO text with the column's own fractional digits, plus `Z`
    when adjusted to UTC.
  - Bytes follow the JSON rules, and an object (non-UTF-8 bytes, INTERVAL) is its JSON text in a quoted field.
  - An average is `<name>__sum` and `<name>__count`.
- A query with no `-o` and no aggregate prints rows; 0.4.1 required `--output`.
- A named `-o FILE` writes Parquet whatever its extension and leaves stdout empty; `-o -` writes stdout (NDJSON by
  default).
  - Local outputs go to a sibling temporary file that is renamed into place, so a failure leaves the old file.
  - An output that is also an input (hard links included) is refused.
  - Overwrites keep the file's mode, and a symlink at the destination is replaced itself.
- `--limit` and SQL `LIMIT` cap the final rows for every format and destination; giving both is an error. `LIMIT 0`
  checks the query and schema without decoding pages. A CSV header row does not count.
- An output column is named by its alias's text: `AS "n m"` names it `n m` and `AS "a""b"` names it `a"b`, with
  surrounding spaces kept.
- Exit codes: 0 success, 1 read/decode/write failure, 2 invalid or unsupported query or option (0.4.1: 1), 141 when
  the reader of stdout closes it. A disk-full flush is 1.

**Answers**
- GROUP BY lists groups in first-appearance order (files as given, then row groups, then rows) at every `-j`; 0.4.1
  used the byte order of their serialized keys. `--unordered` (Lambda: `"ordered": false`) gives up the order, and
  bit-identical float sums, for speed.
- Float sums and averages are summed in one fixed order, so they are the same at every `-j`, budget and decoder; their
  last bits can differ from 0.4.1's.
- Float `min`/`max` order NaN above every number: `max` is NaN if any value is NaN (0.4.1 skipped NaN: `max` of
  `[1, NaN, 2]` was 2, now NaN), `min` skips NaN unless every value is NaN. Of `-0` and `+0`, which compare equal,
  `min` returns `-0` and `max` `+0`.
- DECIMAL results are DECIMAL, with fixed result-type rules:
  - `+`/`-` take the larger scale and one more digit, and `*` adds scales;
  - `sum` is DECIMAL(38, s), `min`/`max` keep the column's type, and `avg` widens it by up to four fractional digits
    (see "What to do"), rounding half away from zero;
  - numeric literals with a decimal point are DECIMAL, and `/` is DOUBLE;
  - a result past 38 digits is an error.

  `-o` writes DECIMAL columns where 0.4.1 wrote DOUBLE, `avg_state`'s `__sum` included.
- BOOLEAN answers are BOOLEAN everywhere (`true`/`false` in JSON and CSV, BOOLEAN in Parquet). That covers keys,
  min/max, `SELECT b AS k` and `CASE ... THEN b END`.
- `SELECT c AS k` writes the same column, renamed: same type, same nullability.
- Integer overflow in `+ - * /` fails the query (`integer overflow in *`, exit 1) instead of wrapping, but only on a
  row the query consumes.
- Arithmetic over a NULL is NULL, as in SQL. `x * 2` over a nullable column gives NULL where `x` is NULL, and the
  output column is nullable. 0.4.1 refused such queries with `nullable values are not supported` (exit 1), and could
  do so after rows had already streamed. NULL rows never raise an overflow or a division by zero. Arithmetic over
  nested columns, and over UINT64, stays refused.
- A count past 2^63 across files is an error (`RowCountTooLarge`), where 0.4.1's unchecked add wrapped.

**Floats in filters**

Every path compares floats in one total order. NaN equals NaN and sorts above every number, `+inf` included, and `-0`
equals `+0`. So `x > c` and `x >= c` keep NaN rows, `x < c` does not, `NOT` is the exact complement, and `x = nan`
and `IN (nan, ...)` match NaN rows. ORDER BY, `min`/`max`, GROUP BY and `count(DISTINCT)` already used this order.

Parquet's float min and max leave NaN out. A row group whose max is below `c` can therefore still hold rows with
`x > c`, and only the chunk's NaN count can rule them out. zpq is exact by default: it skips a float row group or page
for `>`/`>=` only when it is proven free of NaN, by one of these:
- a NaN count of zero, in the chunk's statistics or in the page index (a file written with IEEE_754_TOTAL_ORDER always
  has one);
- a dictionary that holds no NaN;
- zpq's NaN probe, which reads the chunk's values first. It runs for row output, writes and S3 inputs, and for
  uncompressed chunks in aggregates.

On files with no NaN counts (most PyArrow- and DuckDB-written files), such filters can therefore skip fewer row
groups than in 0.4.1. Files zpq writes carry the counts and prune as before. `--trust-stats` now also reads a missing
NaN count as zero, which restores 0.4.1's pruning, and its dropped NaN rows, on request.

The NaN page ({{URL: published nan.html}}) shows the problem on a real file and why zpq stays exact by default. On
the same file, DuckDB 1.5.5 and DataFusion drop the NaN rows when they prune.

A FLOAT literal outside the 32-bit range compares exactly against a FLOAT column (`f > 3.5e38` matches `+inf`). A
literal inside the range is first rounded to 32 bits, as a cast would be, so `f = 0.1` matches the stored 32-bit 0.1.

**Python (libzpq).** `Zpq.query()` rows and `Zpq.run()`'s `agg` give DECIMAL
columns as `decimal.Decimal`, every digit and the scale kept, a scale-0 DECIMAL included. Other numbers are as JSON
reads them. Pass `decimal=False` to get floats. SQL and structured-aggregate responses carry `"decimal": [names]`, so a
client of the C ABI can do the same.

**Refusals that were answers** (each names the column or file)
- Row output and filters refuse repeated columns (LIST, MAP, legacy REPEATED), exit 2; filters refuse them when the
  query is parsed. Copies keep them.
- A `--filter` string comparison must have a quoted literal (or a bare word that names no column) on its right.
- A STRING, ENUM or JSON value that is not UTF-8 is an error (exit 1); the file is invalid.
- Encrypted Parquet, on every path (exit 1).
- Inputs whose DECIMAL scales differ.
- A FIFO or a directory given as an input.
- Files that break the format:
  - an RLE run value wider than its bit width;
  - a FIXED_LEN_BYTE_ARRAY of no length, or a DELTA_BYTE_ARRAY value of another length than its FLBA column;
  - an INT32 past its 8- or 16-bit integer type;
  - a level past its column's maximum, or a level run claiming bytes past its stream;
  - a second dictionary page in a chunk.
- A local input truncated while a query reads it is an error (`InputChanged`), not a crash.

**Accepted now**
- Inputs from different writers whose column annotations mean the same thing (a legacy `UTF8` beside a STRING
  annotation, Thrift fields in another order) copy and re-encode together; 0.4.1 refused them with
  `schema mismatch across inputs`. Different types are still refused.
- INT96 values in any year.
- Float bounds under the IEEE_754_TOTAL_ORDER column order are read and used for pruning. 0.4.1, like 0.4.0, turned
  pruning off for a column order it did not know.
- `-o` of `min`/`max` over a UINT64 column holding 2^63 or more writes UINT64; 0.4.1 refused it with `AggIntTooWide`.
- A page whose V2 header miscounts its nulls is read by its levels, as other readers do.

**Writes**
- A re-encoding write (any filter, `--select` or computed column) cuts its output into row groups by a target, not
  by the input's row groups: a row group closes once it holds 131,072 rows or its values take 64 MiB at their PLAIN
  size (a fixed-width value its width, a byte array 4 bytes plus its length, NULLs nothing). `--row-group-size` and
  `--row-group-bytes` (the requests' `row_group_size` and `row_group_bytes`) set them. Rows from several input row
  groups and files fill one output row group, and one input row group can span two. 0.4.1 wrote one output row group
  per input row group (400 tiny row groups for a 1% filter over 400 inputs). The defaults are near DuckDB's 122,880
  rows: readers that split a file by row group (DuckDB, Polars) read 1M rows held in one row group several times
  slower than in eight.
  Row groups byte-copied whole by a filter that statistics prove matches them still go as they came, closing the
  re-encoded row group before them. A Parquet answer with `--limit`, `OFFSET` or `ORDER BY` is cut the same way; it
  was one row group per batch read.
- The written bytes depend only on the input and the options: the same file at every `-j`, on every machine, at any
  default budget. An explicit `--max-memory` (or a request's `max_memory`) caps re-encoded row groups at a sixteenth
  of it, so the file may depend on that value, never on `-j`. In 0.4.1, a row group too big for its worker was
  written one output row group per slice, sliced by `-j` and by the machine's memory.
- Every re-encoded column chunk is split into data pages that close at 1 MiB of PLAIN values or 20,000 rows (the
  pyarrow and parquet-mr defaults), and gets a page index: per page, its offset and first row (OffsetIndex) and its
  bounds, null count, NaN count and boundary order (ColumnIndex), written after the row groups column by column.
  0.4.1 wrote one data page per chunk and no page index on a filtered write. A dictionary chunk keeps one dictionary
  page.
- Computed `--select` columns are evaluated only for the rows the filter keeps. They used to be computed for every
  row of the row group and then filtered.
- A budget shortfall while decoding a large row group retries smaller slices, down to one row, before the write is
  refused. `-j 1` used to refuse budgets that `-j 16` met (a row group sliced by the size of its first 64 rows), and
  SNAPPY and GZIP reported the refusal as `CompressionFailed`, which skipped every retry.
- Written float statistics leave NaN out of min/max and write zero bounds as `-0.0`/`+0.0`. Every FLOAT and DOUBLE
  chunk zpq encodes gets a `nan_count`, and its page index gets per-page `nan_counts`, so readers can prune it
  exactly. `total_byte_size` is the uncompressed size. Byte-copied chunks keep their source's statistics, and no NaN
  count is invented for them.
- A file whose column data zpq encodes (any filter, `--select`, computed columns, row output or an aggregate written as
  Parquet) is `created_by` `zpq version 0.5.0`. 0.4.1 kept the first input's string, as plain copies and codec-only
  recompressions still do. In such a file, a byte-copied chunk drops a deprecated min/max pair that disagrees with its
  `min_value`/`max_value`, because readers key workarounds for that pair on `created_by`.
- Re-encoded strings choose dictionary (a quarter or fewer distinct and within 1 MiB), DELTA_BYTE_ARRAY (long shared
  prefixes) or DELTA_LENGTH_BYTE_ARRAY; FIXED_LEN_BYTE_ARRAY falls back to PLAIN.
- `--compress-priority size|speed`; `size` (level 3) is the default everywhere.

**Lambda and S3**
- Every S3 wait has a deadline, and a stalled request is retried on a new connection. 0.4.0 and 0.4.1 could hang
  until the Lambda timed out. The defaults are below; the `ZPQ_S3_*_TIMEOUT_MS` variables override them.
  - connect 5 s, TLS handshake 5 s, first byte 10 s, idle 10 s;
  - a request in all 30 s;
  - CompleteMultipartUpload 15 min.
- A CreateMultipartUpload or CompleteMultipartUpload that could not connect is retried. A control-plane failure names
  the request, the point it failed, the attempts and the S3 error code (`"s3"` in the Lambda's error JSON).
- An inline answer (SQL rows, GROUP BY rows) is capped by the request's `max_result_bytes`: by default the larger of the
  query's budget and 1 GiB, and just under the 6 MB Lambda limit on Lambda. Past it the response is a
  `result_too_large` error naming the cap.
- The Lambda stops S3 work a second before its invocation deadline and reports through `/error` instead of being
  killed.
- The Lambda pre-connects to the regional S3 endpoint during init and fetches a footer with one suffix GET.
- Request strictness: a NUL byte in a path, header-breaking bytes in an S3 URL, an unknown `output_codec`, a size of
  `0MB` and a `max_memory` of 0 are refused.
- On Lambda, 8 S3 data requests are kept in flight on arm64 (Graviton) and 16 on x86_64. Each connection's TLS
  stream costs CPU, and a 3008 MB Graviton sandbox has two vCPUs: there, 16 at once finished cold scans later. Only
  that memory size was measured, so the default goes by architecture, not by vCPU count; `ZPQ_S3_IN_FLIGHT`
  overrides it.
- S3 fetch workers waiting for a slot sleep until one frees instead of polling, and an aggregate whose input is
  fetched through the read-ahead window takes full batches from its first fetch. Only a read that may stop early (a
  print with `--limit`) still starts small.
- On macOS, a pooled S3 connection the server has reset is retried at once on a fresh connection, without backoff or
  charging the retry budget, as on Linux. Before, macOS counted it as a failed read.

### Memory ceiling: `--max-memory`

`--max-memory` (the Lambda's and libzpq's `max_memory`) is one budget per query, and it does not depend on `-j`.
Give it as bytes, or as a number (fractions allowed) followed by `K`, `M`, `G` or `T`, with or without a `B`, in any
case, in powers of 1024: `--max-memory 2GB`, `1.5g`, `1073741824`. A space, an exponent or a `MiB` spelling is
refused (exit 2). It is now in the help's usage synopsis, with its syntax, default and an example.
Everything an aggregate, a Top-N or a write holds at once draws from it **before** allocating:
- GROUP BY tables and `count(DISTINCT)` sets, which draw in proportion to their size;
- each worker's decoded row groups, sliced string dictionaries, and a local reader's read-ahead;
- the S3 footer;
- a Top-N's heaps, kept rows, gather and ranking decode;
- the merge, the answer and its encoding;
- scalar string `min`/`max` winners;
- a write's encoded output in flight.

In 0.4.1 it bounded GROUP BY entries only.

**Outside the budget** is a fixed slack: the binary, thread stacks, the mapped input, allocator bookkeeping, each scan
worker's first 2 MiB of decode memory, 16 MiB for a GROUP BY's merge and answer past its tables, and 32 MiB for one
decode (the last retry below, or a write's row group sliced on its writer).

**Default:**
- On Linux, 80% of the memory reported available, but no more than three quarters of a cgroup v2 `memory.max`.
- On Lambda, three quarters of the function's memory size.
- On macOS, half of physical memory.
- 512 MB where none of these can be read.

Under a cgroup limit, the default answers the queries it answered before 0.5.0's ceiling, and some that the cgroup
used to kill.

**When a query does not fit**, a GROUP BY or aggregate scan is run again from the start, each time on a narrower path,
and the answer is the same whichever path answers:
1. the plan the planner chose;
2. without private partition runs, if the refused scan used them;
3. without each fast path the refused scan used (dense fold, spill, count(DISTINCT) pairs, cost-chosen shared
   partitions); a plain grouping chosen in place of an exact count cut gives way to that cut;
4. where several workers' tables were refused and shared partitions can fit: forced shared partitions, folding a
   partition's groups at a time;
5. on one worker, where one worker may fit, or where decode or merge memory was refused;
6. on one worker, with decoding on its own 32 MiB budget (row groups past half of it are decoded in slices), where
   decode memory was refused;
7. otherwise the query fails, exit 1, with:

   ```
   zpq query: the query needs more memory than --max-memory allows
   ```

   (`--summary=json`: `{"type":"error","ok":false,"code":"ExceededMemoryBudget",...}`). At most seven scans run.

A parallel Top-N that does not fit runs on the serial path, which holds its kept rows and decode in the same budget.

**Slicing large row groups.** A row group too big for a worker's share is decoded, filtered and aggregated, printed or
written a slice of rows at a time. One that cannot be sliced (a nested column) is refused with `RowGroupTooLarge`
before it decodes. A write whose row group does not fit beside its producers hands it to the writer, which slices it;
the slices never show in the output, whose row groups are cut from the rows alone. A slice the budget refuses is
decoded again at half its rows. A re-encoding write also holds the rows of one output row group, decoded, until it
is encoded, so a budget below about four times `--row-group-bytes` can refuse it unless `--max-memory` is given
explicitly (which shrinks the row groups to fit).

**S3 read-ahead.** S3 inputs are fetched just ahead of the readers and released behind them (Linux), in a window of a
quarter of the budget, clamped to 64 MiB–1 GiB (at most 128 MiB on Lambda; `ZPQ_S3_WINDOW_KIB` overrides it).

`--profile-summary` reports the budget's peak.

A query close to its budget can now take noticeably longer: it pays for a refused parallel scan before the narrower
rerun.

### JSON output for binary, UUID, INTERVAL, BSON, GEOMETRY and BOOLEAN

Every value printed as JSON round-trips to its stored bytes, and no two distinct values print alike:

| Column | JSON value |
|---|---|
| STRING / UTF8, ENUM, JSON | a string; a value that is not UTF-8 is an error naming the column (exit 1) |
| no annotation (BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY) | a string when the bytes are UTF-8, else `{"base64":"..."}` |
| BSON, GEOMETRY, GEOGRAPHY | always `{"base64":"..."}` |
| UUID | lowercase `8-4-4-4-12` text |
| legacy INTERVAL | `{"months":m,"days":d,"millis":ms}` |
| BOOLEAN | `true` / `false`, as a row, a GROUP BY key or a min/max |

Base64 is the standard alphabet, padded. A string never equals an object, so `{"base64":"/w=="}` (the byte `ff`) and
the text `"/w=="` stay distinct. This applies to rows, GROUP BY keys, `min`/`max`, libzpq SQL NDJSON and the Lambda's
`agg`. Filters, ordering and `min`/`max` compare the stored bytes, unsigned. A computed string (`CASE`, `||`) is text.
DECIMAL and FLOAT16 over FIXED_LEN_BYTE_ARRAY are numbers. `-o` Parquet output is unaffected.

### New SQL surface

- `ORDER BY` over aggregate results, keys, and terms the SELECT list lacks; `LIMIT` and `OFFSET`.
- `ORDER BY` over plain rows, with or without `LIMIT` (ties by input position).
- `HAVING`, comparing aggregates or keys with literals.
- `count(DISTINCT x)`, exact.
- `avg_state(x)` (also in `--aggregate`), the mergeable `{sum, count}` form of `avg(x)` for fan-out.
- GROUP BY keys as expressions (bound by value), SELECT positions or aliases; ORDER BY and HAVING on a quoted alias.
- Searched `CASE WHEN ... THEN ... [ELSE ...] END` (a branch is evaluated only on rows that take it) and
  `strlen(s)` (bytes; NULL for NULL).
- `coalesce` takes any number of arguments of any kind: columns, literals or expressions (`coalesce(x * 2, y, 0)`).
  Each argument is evaluated only on the rows every earlier one left NULL, so a fault in it counts only where it is
  the answer.
- Filters (SQL `WHERE`, `FILTER (WHERE ...)` and `--filter`):
  - grouping parentheses, and `NOT` over a group (three-valued), nested at most 32 deep;
  - `NOT BETWEEN`, `<>`, and quoted text containing keywords, with `''` for a quote;
  - a BOOLEAN column alone as a predicate (`WHERE b`, `WHERE NOT b`, `CASE WHEN b`), read as `b = true`;
  - `NULL` in an `IN` list, as a `LIKE` pattern or as a `BETWEEN` bound, read as SQL's NULL:
    `x NOT BETWEEN NULL AND 5` keeps the rows past 5.
- STRUCT and LIST columns by name:
  - in rows, `SELECT st` is refused (exit 2), naming a leaf to select instead (`st.a`);
  - with `-o`, a SELECT of bare columns in the file's order keeps a STRUCT, LIST or MAP whole, as `--columns` does.
- DECIMAL literals and exact DECIMAL arithmetic (see Behaviour changes).
- `--explain` prints the aggregate plan as JSON without reading data pages.
- Date and time functions over DATE, TIMESTAMP and integer columns (UTC, no time zones):
  - `make_date(days)` reads an integer count of days as a DATE; in a filter it still prunes by the column's
    statistics;
  - `epoch_ms(ms)` reads integer milliseconds since the epoch as a TIMESTAMP;
  - `date_trunc(part, x)` and `date_part(part, x)` (also `datepart`), with `EXTRACT(part FROM x)` read as
    `date_part`. Parts: `microsecond`, `millisecond`, `second`, `minute`, `hour`, `day`, `dow`, `isodow`, `doy`,
    `week` (ISO), `month`, `quarter`, `year`. Another part is refused (`unsupported part for date_trunc/date_part`).
  - A value outside the type's range is an error, raised only for rows that are present and wanted.
- A DATE column compared with an untyped date-time literal (`d = '2013-07-01 12:00:00'`) compares as that day: the
  literal's time of day is dropped. Typed literals (`TIMESTAMP '...'`) are still refused.
- `regexp_replace(s, pattern, replacement [, options])` with RE2 syntax, on an engine whose time is linear in the
  text. Options: `g` (every match), `i`/`c` (case), `s`/`m`/`n`/`p` (whether `.` matches a newline), `l` (literal
  pattern). `\p` classes, `\C`, `\Q..\E`, backreferences and case-insensitive non-ASCII text are refused.

Not supported: `%` (refused as `operator % is not supported`), the simple `CASE x WHEN` form, joins.

### libzpq and Python (SQL is EXPERIMENTAL)

- `libzpq` exposes the Lambda's JSON request handler through seven C functions (`include/zpq.h`, ABI version 1):
  - local paths and `s3://` URLs;
  - aggregates and writes;
  - shared S3 connections and footers per context;
  - a context memory ceiling, shared by its queries in arrival order.

  Build it with `zig build libzpq -Doptimize=ReleaseFast`.
- `python/zpq.py` binds it with ctypes (no compiled extension); `python/zpq_service.py` is a small HTTP service.
- **SQL requests are EXPERIMENTAL in 0.5.0**, and their request and response shapes may change.
  - Send `{"sql": "...", "parallelism": n}`, or call `Zpq.query()` (rows as dicts) or `Zpq.query_raw()` (NDJSON
    identical to the CLI's stdout).
  - The binding has no Arrow export.
  - A SQL request cannot write a file (`output_url` is excluded); use a structured request with `output_url` to write
    Parquet.
- DECIMAL values come back from `query()` and `run()` as `decimal.Decimal` by default (`decimal=False` for floats),
  using the response's `"decimal"` list of column names.
- Also experimental: the response's `pool` and `profile` members, the Python API and the HTTP service.
- libzpq never raises or resets SIGPIPE in its host, and runs each request on a stack of its own when the caller's
  stack is short. A local input truncated while libzpq reads it raises SIGBUS in the host; write a new file and
  rename it instead.

### `zpq inspect`, completions, man page

- `zpq inspect FILE... [--format json] [--detail]` reports each file without decoding data.
  - It covers the footer, the schema, the row groups and each column chunk: codecs, encodings, sizes, statistics with
    their exactness, each float chunk's NaN count, and whether a page index or Bloom filter is present.
  - The JSON has `schema_version: 1`. Values are strings, so 64-bit and DECIMAL bounds do not round.
  - `--detail` reads bounded page, index and Bloom metadata (8 MiB).
  - A file that fails is reported in place, and the command exits 1.
- Bash, zsh and fish completions and a man page are in `packaging/`, generated from the CLI's help text. The man page
  is regenerated for the release, including `--trust-stats` and missing NaN counts.
- `zpq --version` prints the version and build revision. A pre-release build carries its tag
  (`zpq 0.5.0-rc2 (<rev>)`), and the same version is in the `created_by` of files it writes, its archive names and
  `release.json`. `tools/package_release.py --tag v0.5.0-rc2` (or `zig build -Dprerelease=rc2`) builds one, and
  refuses a tag that does not name `build.zig.zon`'s version.
- Release archives are self-contained. Beside the binary, man page, completions and `share/zpq/tiny.parquet`, they
  ship `share/doc/zpq/`: `getting-started.md` (a filtered read, a GROUP BY with `avg`, and a computed Parquet write,
  each with its exact output against `tiny.parquet`), `output-format.md` and `binary-output.md`. Help names these
  guides, and no longer points at the README, which the archive does not carry. Packaging fails if a shipped doc
  names a file the archive lacks. The Homebrew formula installs the guides.

### Homebrew

A formula is staged in `packaging/homebrew/zpq.rb` for macOS on Apple silicon and Linux (arm64 and x86_64, static
musl). It installs the binary, completions, man page and a test fixture. It is not a published tap yet.
{{BREW: tap name and install command, once published}}

### Also new

- Split-block Bloom filters: `=` and `IN` prune row groups by a chunk's Bloom filter, or by its dictionary when the
  chunk is fully dictionary-encoded; `--bloom-filter COL[:FPP]` (Lambda: `bloom_filters`) writes them; byte copies
  carry them.
- `--profile TRACE.json` (Perfetto) and `--profile-summary[=text|json]`; the Lambda takes `"profile"` and
  `"profile_url"`.
- `--unordered`.
- `--compress-priority size|speed`.
- Explicit local reads on Linux (`ZPQ_IO_PROFILE`, `ZPQ_IO_WINDOW_MIB`, `ZPQ_IO_THREADS`).
- The summary reports `total_us` beside `total_ms`.
- `--cache` (libzpq `"cache": true`) reads local inputs through the page cache, never `O_DIRECT`, so the next query on
  the file runs warm.

## 0.4.1

**Fixes incorrect results from 0.4.0. Upgrade if you use `zpq query --query` with `NOT`.**

zpq 0.4.0 could return incorrect results, with no error, for a SQL `WHERE` clause (or an aggregate `FILTER (WHERE ...)`)
that applies `NOT` to a parenthesized `AND`/`OR`. For example, `WHERE NOT (x > 5 AND y < 3)` was evaluated as
`WHERE (NOT x > 5) AND y < 3`. The `--filter` flag was not affected, and neither was SQL without `NOT` over a group.

What to do: upgrade to 0.4.1, and re-run any 0.4.0 `--query` whose `WHERE` or `FILTER` applies `NOT` to a parenthesized
group. Until you can upgrade, rewrite such a predicate without the outer `NOT` (`NOT (a AND b)` is `NOT a OR NOT b`;
`NOT (a OR b)` is `NOT a AND NOT b`).

In 0.4.1, `NOT` is pushed down to the comparisons, keeping SQL's NULL semantics. Since the filter grammar is a flat OR
of ANDs, a predicate that still needs grouping after that (e.g. `NOT ((a AND b) OR c)`) is refused with an error
instead of evaluated differently.

0.4.1 also refuses SQL conditions that 0.4.0 misread and could answer incorrectly. Each condition must now be
`column op literal`, `LIKE` (without `ESCAPE`), `IS [NOT] NULL`, or `IN`/`BETWEEN` over literals. Refused are: `NULL`
as a value (0.4.0 compared against the string `'NULL'`, so `s NOT IN ('a', NULL)` returned rows where SQL returns
none), another column, an expression, `CAST` or `COLLATE` as a value (0.4.0 compared against their text), and a string
literal or column name containing a quote, ` AND `, ` OR ` or ` BETWEEN ` (or a comma, inside an `IN` list).
`x NOT BETWEEN lo AND hi` now works in SQL, and `a OR (b OR c)` is accepted instead of refused.
