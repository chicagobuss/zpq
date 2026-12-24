# What zpq can do

What each part of zpq reads, filters, computes, aggregates and writes.

**Read** standard Parquet — V1 + V2 data pages; PLAIN / RLE / RLE_DICTIONARY / DELTA_BINARY_PACKED /
DELTA_LENGTH_BYTE_ARRAY / DELTA_BYTE_ARRAY / BYTE_STREAM_SPLIT encodings; SNAPPY / ZSTD / GZIP / LZ4_RAW / UNCOMPRESSED
codecs, plus the deprecated LZ4 codec in each container writers used for it (parquet-mr's Hadoop framing, a bare LZ4
block, an LZ4 frame); all physical types including FIXED_LEN_BYTE_ARRAY; flat, struct, and LIST/MAP nested schemas.
Row output and filters refuse repeated columns (LIST, MAP, legacy REPEATED); copies keep them. Bytes print losslessly:
text when UTF-8, else `{"base64":...}`; UUIDs and INTERVALs in their own forms
([docs/binary-output.md](binary-output.md)).
Encrypted Parquet is refused: zpq does not decrypt.

**Filter** with `= != <> < <= > >=`, `IN` / `NOT IN`, `[NOT] BETWEEN x AND y`, `[NOT] LIKE`, `[NOT] ILIKE`, `IS [NOT] NULL`, `AND` /
`OR` / `NOT` and grouping parentheses (`--filter`: at most 33 deep), plus row-group stat pruning and Hive-partition pruning
before any bytes are fetched. Keywords and parentheses inside a quoted literal are the literal's; a quote inside one is
doubled (`'O''Reilly'`), and an unterminated quote is an error. NOT is three-valued: a row whose operand is NULL
passes neither `p` nor `NOT p`. `ILIKE` takes a literal ASCII pattern and folds ASCII letters (and the two characters whose lower case is
`k` and `i`: KELVIN SIGN and I WITH DOT ABOVE) as DuckDB's `lower` does; a pattern with another non-ASCII character is refused
(`IlikePatternNotAscii`). DATE / TIME / TIMESTAMP columns take quoted literals
(`'2024-01-01'`, `'2024-01-01 12:00:00.25'`, `'12:00:00'`) compared exactly: a literal finer than the column's unit is
not rounded to it. In SQL a literal may be typed and a constant folded: `DATE '1998-09-02'`, `TIMESTAMP '1998-09-02
10:00:00'`, `CAST('1998-09-02' AS date)`, `'1998-09-02'::DATE`, `CAST('0.055' AS DECIMAL(15,2))` (0.06: ties round away
from zero, as in DuckDB), `DATE '1998-12-01' - INTERVAL '90' DAY` (DuckDB adds an interval to a DATE as a TIMESTAMP,
the months first with the day clamped to the month's length), `.06 - 0.01`, `24 + 1`. Leading-dot (`.5`, `1.`),
exponent (`1e2`, `1e-2`), and digit-separator (`1_000`, `1_000.5`) numeric literals are accepted in SELECT, WHERE
(including integer comparisons, `IN`, and `BETWEEN`), window `ORDER BY`, and `--select`/`--aggregate` fragments. A number with an exponent, or
with a point and more than 38 digits, is a DOUBLE, as in DuckDB; any other is an integer or a DECIMAL. A FLOAT column
compares with a DOUBLE as it is (`f = 1e-1` finds no FLOAT 0.1) and with any other number in FLOAT (`f = 0.1` finds it);
one DOUBLE in an `IN` list or a `BETWEEN` makes the whole of it DOUBLE. `--filter` rounds every number to FLOAT there.
A typed literal compares with a column of its own kind: DATE and TIMESTAMP with DATE and TIMESTAMP columns (a TIMESTAMP against a DATE keeps its time of
day, as DuckDB compares them as TIMESTAMPs), DECIMAL with a numeric column. Against any other column it is refused
(`TypedLiteralColumn`), as is an INTERVAL anywhere but added to or subtracted from a DATE or TIMESTAMP literal, a
fraction of a whole-number unit, a cast to another type, and `/` or `%` in a constant. Constants keep DuckDB's types and
ranges, and what DuckDB refuses is refused by name, never wrapped, clamped or aborted on: an integer constant has the
narrowest of INTEGER, BIGINT and HUGEINT that holds it after its sign (`-2147483648 - 1` overflows INTEGER), an INTERVAL
component fits its field (32-bit months and days, 64-bit microseconds) before any other can cancel it, a TIMESTAMP stays
within year 294247 (a DATE plus an INTERVAL included), a decimal stays within 38 digits, and a DATE or TIMESTAMP
literal that does not convert to a column's timestamp type (`TemporalOutOfRange`: TIMESTAMP_NS stops at year 2262)
is refused. In a SELECT, an aggregate argument, a GROUP BY key or a WHERE
expression, a DATE or TIMESTAMP literal (and `CAST` or `TRY_CAST` of a constant text to one) is a value of its type,
as a column of it is: `date_diff('day', DATE '2024-01-01', d)`, `SELECT DATE '2024-01-01' AS x` (written as a DATE);
a `TRY_CAST` of text that is no date or timestamp is NULL of that type, as in DuckDB, and `CAST` of it is refused.
`DATE - DATE` is the BIGINT number of days between them, as in DuckDB; `DATE + INTEGER` and `DATE - INTEGER` give
the day count as an integer (DuckDB's is a DATE of that day). The difference of two times otherwise (`DATE - TIMESTAMP`, `TIMESTAMP - TIMESTAMP`) is an
INTERVAL in DuckDB, which zpq does not compute, and the rest of arithmetic on a time (`-d`, `d * 2`, `ts + 1`) DuckDB
refuses: both are refused (`TypeMismatch`), naming the operator and the operands' types.
In SQL a WHERE comparison may also set two expressions against each other (`l_commitdate < l_receiptdate`,
`l_extendedprice * (1 - l_discount) > 50000`, `abs(a - 25) < z`). Numbers of any lane compare exactly unless one side is
DOUBLE, strings byte by byte, and dates and times only with those of the same type and unit, never with a number
(`TypeMismatch`; `epoch_us(ts)` is a TIMESTAMP's number). A FLOAT column, or abs, coalesce, least,
greatest, floor, ceil or CASE of FLOATs alone, compares as FLOAT; FLOAT arithmetic (`f + i`, `round(f)`) is refused,
since SQL rounds each of its steps to FLOAT and zpq computes in DOUBLE. A row where either side is NULL passes neither
the comparison nor its NOT. A side is evaluated only over the rows earlier conjuncts kept, so `z > 0 AND b / z > 3`
divides no zero. No statistic prunes such a comparison yet. IN and BETWEEN also take a computed left side, as in
`substring(phone, 1, 2) IN ('13', '31')`. A searched CASE or aggregate FILTER can compare an expression with a literal
(`CASE WHEN a - b <= 30 THEN 1 END`). List members, range bounds, LIKE patterns and comparison values
in CASE and FILTER still cannot reference other columns.

**Joins** (`zpq query --query`): N:1 star and snowflake equi-joins over local or S3 Parquet files (`INNER`, `LEFT [OUTER]`, comma join), standalone two-base-table `RIGHT [OUTER] JOIN ... ON`, `SEMI` (`IN (SELECT ...)`, `EXISTS`), `ANTI` (`NOT IN (SELECT ...)`, `NOT EXISTS`), single-column `USING` (two-table `INNER` and `LEFT` joins only), self-joins, composite join keys, and joins over single-table CTEs or derived tables. Top-level `WHERE` `AND` subqueries in `IN` / `NOT IN` (multi-table, `GROUP BY`, `HAVING`, compound set operations, or nested subqueries, preserving NULLs for `NOT IN`), correlated positive `IN`, and correlated `[NOT] EXISTS` (qualifying unqualified outer references in single-table subqueries, staging multi-table or grouped `[NOT] EXISTS` on equality ties to one outer table, and rewriting `EXISTS` with key equalities plus one `inner.x <> outer.x` condition via `min`/`max` per key) rewrite into `WITH` tables joined through the `SEMI` / `ANTI` paths; correlated `NOT IN`, `NOT EXISTS` with `<>`, `EXISTS` with other cross-table residual conditions or `OR`, `EXISTS` aggregates without `GROUP BY`, and `IN ... LIMIT` stay refused by name (`SubqueryNotSupported`, `ExistsSubquery`, `SubqueryLimitNotSupported`). The probe (fact) side may be a glob or file list; each build (dimension) table is a single Parquet file that must fit in `--max-memory` (`JoinBuildExceedsBudget`, exit 1) and be unique on its join key (`DuplicateBuildKey`, exit 1; for an `INNER` join whose build side has duplicate keys while the probe side is unique, zpq flips the build). `INNER`, `CROSS`, comma and `LEFT [OUTER]` joins (including bushy `a LEFT JOIN (b JOIN c)`) of local files outside those rules — keys repeated on both sides, tables joined in a cycle, a condition over two tables that is no key (including `ON` conditions on a `LEFT JOIN` and `WHERE` predicates over a null-supplying side), single-table expression join keys (`a.k = b.k + 1`), keyless `CROSS JOIN`s, several files on a build side, a build or joined rows that don't fit `--max-memory` — run as a hash join: each table is filtered into memory (or a scratch file under the temporary directory, past `--max-memory`), smallest first, each later one only where its keys are among those a condition left of the tables before it (when that saves work and never pruning a preserved side or through an earlier outer join), the largest staged table (for `INNER` plans, or in table 0's `INNER`-only component when a `LEFT` join is present; ties keep the earlier table in `FROM` as probe) is read as the probe against the others, and aggregates, with a `GROUP BY` or without, fold the joined rows as they come while any other query, or a `count(DISTINCT ...)` without `GROUP BY`, reads them from a scratch file. A multiplying keyless `CROSS JOIN` whose stored rows exceed `--max-memory` stops cleanly with `ExceededMemoryBudget` (exit 1), while aggregates that fold in place run without a product byte bound; DuckDB streams large cross products lazily vector-by-vector rather than failing up front. Output row order follows the chosen probe table's input order (with matching build rows in build input order, and unmatched `LEFT` probe rows emitted in probe position with `NULL`s), byte-for-byte identical at every `-j` and `--max-memory`; because table sizes pick which table probes, a `LEFT` or `INNER` join's row order can differ from the written left table (use `ORDER BY` for a specified SQL order). `GROUP BY` over a join emits groups in first-seen order over that probe/build stream, identical at every `-j`. Keys are integers of any width and DECIMALs of any scale, which compare with each other by value, dates, times, timestamps and UUIDs, each with its own kind, or text and BLOBs, which compare by their stored bytes; other pairs refuse as `JoinKeyType` or `JoinKeyTypeMismatch` (exit 1), whichever table is smaller (`IN` and `EXISTS` take no DECIMAL or UUID key). Its other columns may be of any type but `LIST`, `MAP` and `STRUCT`. zpq reads an `INTERVAL` as its stored 12-byte tuple, so a hash join refuses the uses where raw bytes disagree with SQL: an `INTERVAL` can be shown, counted and tested for NULL, while `min`, `max`, comparisons, `ORDER BY`, `GROUP BY`, `DISTINCT` and any expression on one are `JoinIntervalUse` (exit 1), as its bytes sort 256 days before 20 and distinguish 30 days from a month, which SQL holds equal. An `INTERVAL` is not handed to an outer query (a `WITH`, a subquery, a set operation), which could use it in those ways. `SELECT *`, `t.*` and `USING` name their columns as DuckDB does (a repeated name becomes `id_1`). `--explain` doesn't show this plan, and what it refuses keeps the error of the N:1 rules (`JoinNonUnique` when no side is unique). A standalone two-base-table `RIGHT [OUTER] JOIN ... ON` normalizes to an N:1 `LEFT` join with the right table preserved as the probe and the left table as the null-supplying unique N:1 build side, under the same single-side `ON`/`WHERE` rules as `LEFT JOIN`: cross-side or preserved-side `ON` predicates refuse as `LeftJoinOn` (exit 1), `WHERE` predicates reading the null-supplying side refuse as `LeftJoinWhere` (exit 1), and duplicate build keys on the left side refuse as `DuplicateBuildKey` (exit 1). Joins read at most 64 tables (`JoinTooManyTables`, exit 1). A join, an `IN (SELECT ...)` or an `EXISTS` does not read a struct's field by a three-part name (`t.s.v`): `JoinNestedColumn`, exit 1. Refused as `UnsupportedJoin` (exit 1): multi-table or compound `RIGHT JOIN`, `RIGHT JOIN ... USING`, `NATURAL RIGHT JOIN`, `FULL [OUTER] JOIN`, and non-tree or M:N shapes among S3 files or beside a subquery. CSV inputs do not join directly (write Parquet first). Non-aggregated row-output joins run as grouped rows held in memory: rows past `--max-memory` refuse as `JoinRowsExceedBudget` (exit 1) where the hash join doesn't take over. The hash join also runs those with a `FLOAT` or `DOUBLE` column, a `SELECT *` or an unaliased expression; where it can't (non-hash-join `RIGHT` routes, S3 files, beside a subquery, a `LIST` in the `*`), they refuse as `JoinRowsFloat` (exit 1) and `JoinRowsShape` (exit 2).

**Set operations** (`zpq query --query`): `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` of two or more SELECTs, each an ordinary
query of its own (a scan, an aggregate, a GROUP BY, a DISTINCT, `SELECT *`), grouped as DuckDB groups them (INTERSECT
first, then UNION and EXCEPT left to right, parentheses honoured), with the trailing ORDER BY, LIMIT and OFFSET applying to the whole
result and a parenthesized SELECT keeping its own. The result is named by the first SELECT. NULLs are equal in UNION,
INTERSECT and EXCEPT, as are all NaNs and the two zeros (which one is printed is arbitrary, as in DuckDB). Each SELECT runs
in memory when it fits under `--max-memory`, or spills to a `0700` scratch Parquet directory (beside the output, else
`TMPDIR`, else `/tmp`), a pass renames and casts its columns, and the operator is a query over those stages; any scratch
directory is removed when the query ends or fails, and each branch releases its memory before the next starts. The output
may not be a file any branch reads, as for a plain query (`BadArgs`, a hard link or symlink to it included). The
two sides' column types must be equal, or a `NULL` literal branch (which takes the other branch's type when that is an
integer, DOUBLE, VARCHAR, DECIMAL, DATE, TIMESTAMP or BOOLEAN), or integers of any width (BIGINT), or an integer with a
DOUBLE (DOUBLE); a column of those types that is non-null on one side and nullable on the other is widened to nullable.
Any other difference is `SetOperationTypes` (a FLOAT with a DOUBLE, DECIMALs of different scales, a DATE with a TIMESTAMP,
text with a number, unsigned integers of different widths), a different column count is `SetOperationColumns`, and a
FLOAT, unsigned-integer, TIME, or UTC-adjusted or non-microsecond TIMESTAMP column that is nullable on one side only is
`SetOperationNullability` (exit 1 once branches have run). Such a column compares by its type, not by how the file
spells it: the old ConvertedType annotation and the LogicalType one count as the same type, while a UTC-adjusted
TIMESTAMP and a local one stay different types, and the output keeps the first branch's annotation as its file wrote it. `INTERSECT ALL`, `EXCEPT ALL` and `UNION [ALL] BY NAME` are refused
(`SetOperationAll`, `SetOperationByName`, exit 2), as are an ORDER BY or LIMIT before an operator without parentheses
(`SetOperationOrder`, exit 2) and a parenthesized combination with its own ORDER BY or LIMIT (`SetOperationNesting`, exit 2). `--explain`
is not available for them, libzpq and the service run them as the CLI does (the Lambda build has no SQL), and
`--summary=json` describes the last query. Integers of different widths come out as INT64.

**Grouping sets** (`zpq query --query`): `GROUP BY ROLLUP (...)`, `CUBE (...)` and `GROUPING SETS (...)`, alone or beside plain
keys and each other (the elements of a GROUP BY multiply, as DuckDB's do; a repeated set repeats its rows), with
`GROUPING(k, ...)` and `GROUPING_ID(k, ...)` (a BIGINT, the first key the highest bit), WHERE and HAVING per set, and one
ORDER BY / LIMIT / OFFSET for the whole result. The empty set is a scalar aggregate, so ROLLUP over no rows gives its grand-total
row, as DuckDB. A query is run as the UNION ALL of one GROUP BY query per set (the set-operation driver above): ROLLUP of n
keys scans its input n + 1 times and CUBE 2^n times, at most 64 sets (`GroupingSetsTooMany`). A key that some set leaves out
must be a column or the alias of a select item that is one (`GroupingSetsKey`), and its output is NULL in that set, as is what
a select item computes from it (`coalesce(a, 'all')` reads `all` there). Refused by name:
`SELECT DISTINCT` over grouping sets whose select items are the keys and aggregates themselves (`GroupingSetsDistinct`), ROLLUP or CUBE inside GROUPING SETS (`GroupingSetsNesting`), and
`GROUPING` of anything but a grouping key (`GroupingSetsGrouping`). A grouping-set query stands alone: as a branch of a set
operation it is not rewritten. Lists follow DuckDB's grammar: one trailing comma is ignored (`GROUPING SETS ((a),)`), any
other empty entry and an empty `ROLLUP ()`, `CUBE ()` or `GROUPING SETS ()` are syntax errors, and `()` among the sets is the
grand total. A HAVING that names a key a set leaves out reads it as NULL there (`HAVING a IS NOT NULL` drops the grand-total
row); `count(a)` and the like keep reading the column.

**CTEs and subqueries in FROM** (`zpq query --query`): `WITH a AS (...), b(x, y) AS (...)` (a later CTE may read an earlier
one, `[NOT] MATERIALIZED` is accepted), `WITH` inside any subquery (an inner name shadows an outer one), and a SELECT in
parentheses in FROM or JOIN, with or without an alias and a column list (`(SELECT ...) AS t(x, y)`), nested to 1,000 levels (past that: `QueryTooDeep`).
Names compare without case, quoted or not; a quoted string in FROM is always a file. A column list names the first columns,
and names past the columns are ignored, as in DuckDB. A filter of one file (`SELECT * FROM 'f' [WHERE cond]`, the condition
qualifying no column) read as the one table of a SELECT is inlined: the SELECT reads the file and ANDs the condition into
its WHERE, so it costs what the query written without it does, and the scan reads only the columns the query names. A
body that names its columns is staged: inlined, the query would see the file's other columns, which could shadow the
names it gives the CTE or its aliases. Any query that reads a staged file reads
it as Parquet, whatever `--input-format` says. Every other CTE that is read, and every other
subquery in FROM, runs once, before the query, as an ordinary query (a join, a GROUP BY, a set operation, windows) into
in-memory stage storage when it fits under `--max-memory`, or spills to a `0700` scratch Parquet file in the directory
set operations use, which the query reads where it named it. Guarded stage-boundary rewrites are enabled by default
(`ZPQ_STAGE_REWRITE=0` disables them) to push eligible filters, projections, limits, and ordering across stage boundaries
while preserving exact answers. An error in a row, group or column the query does not need may not be raised.
A CTE read twice is
computed once and its stage read twice: inlining one read twice would scan
its inputs twice. A CTE nothing reads is not computed. A staged body computes its every column, so a CAST that fails in a
column the outer query never reads is still an error (DuckDB skips it). Refused
by name: `WITH RECURSIVE` (`CteRecursive`), two CTEs of one name (`CteDuplicate`), a CTE that reads itself (`CteCircular`),
`LATERAL` and a subquery in FROM that qualifies a column of a table to its left, which DuckDB runs as LATERAL
(`LateralNotSupported`), and a WITH list or alias that does not parse (`SqlParseError`). A join over CTEs is a join of files,
under its rules. A join's plain rows (or a projection's with an `IN (SELECT ...)`) run as their groups, each shown as often
as it occurs, and are held in memory: rows past `--max-memory`, a FLOAT or DOUBLE column among
them (a group's float key is not a row's value), and `SELECT *` or an expression without `AS` go to the hash join, or are
`JoinRowsExceedBudget`, `JoinRowsFloat` and `JoinRowsShape` where it can't run them. `--explain` is not available. libzpq and the service run them as the CLI does, and refuse a request
whose staged files hold more than its memory budget (`ScratchTooLarge`). A refusal exits as the stage that refused would on its own (see [exit status](cli-output-contract.md)), and `--summary=json` describes the last query.

**A subquery as a value** (`WHERE x > (SELECT avg(y) FROM 'f')`): in `WHERE`, `HAVING`, `SELECT`, a join's conditions and any
expression in them. It must give one column. No row is NULL, as in DuckDB, and more than one row is `SubqueryRows`. Each
subquery runs once, before the query, under the same memory limit, and its value compares as a column of its type does: a
FLOAT column against a DOUBLE value compares as DOUBLE, and an integer does not compare with a DATE. It sees the
query's `WITH` tables. Types: integers, DECIMAL, DOUBLE, DATE, TIMESTAMP, VARCHAR and BOOLEAN. An unsigned or
millisecond-timestamp value is compared, but refused inside an expression, and as a `SELECT` item. Refused by name
(`SubqueryNotSupported`) for an uncorrelated scalar subquery: a value that is a FLOAT, a TIME, a timestamp with a time
zone or nanoseconds, NaN, an infinity, or text with a NUL. A correlated scalar subquery in a top-level `WHERE` comparison
(`=`, `<>`, `<`, `<=`, `>`, `>=` over `sum`, `avg`, `min` or `max` with equality ties `inner.k = outer.k` to
non-null-supplied outer tables, no `GROUP BY`/`HAVING`/`ORDER BY`/`DISTINCT`/`LIMIT`/window) is rewritten into a grouped
`WITH` table joined on its correlation keys, so unmatched outer rows are provably dropped by the `WHERE` comparison; its
returned aggregate follows grouped-query and join type rules (including `FLOAT` and `NaN`). Refused by name
(`SubqueryNotSupported`): correlated scalar subqueries in `SELECT`, `HAVING`, `OR`, `NOT`, `IS NULL`, `COALESCE`, `CASE`,
with `count`, with an inner `ORDER BY`, or over empty groups that are not provably false. A `SELECT`
item that holds a subquery needs an alias. `--explain` is not available.

**Expression depth.** A query's expressions may nest as deep as DuckDB 2.0's `max_expression_depth` allows, 1000 by default. The
depth counts the expression nodes on the longest path under a clause's expression (an operator, a call, a cast, a CASE, a leaf), and a
run of one `AND` or of one `OR` counts once, as DuckDB's flattened conjunctions do. At the parser ceiling, 994 operators in a
`SELECT`, `GROUP BY` or `ORDER BY` chain—and 993 in a `WHERE`, `QUALIFY` or `HAVING` comparison, or 992 in a join's
`ON a.id = b.id AND b.id < chain`—are refused as `QueryTooDeep` (exit 2), matching DuckDB. A constant chain on the value side
of a `WHERE` or join `ON` comparison (`WHERE id < 1 + 1 + ...`) is folded to a literal, so at the default limit 992 operators
answer in `WHERE` (991 in `ON`). A subquery held by an expression (`IN (SELECT ...)`,
`EXISTS`, a scalar subquery) costs six levels, as it does DuckDB; a derived table, a CTE and the branch of a set operation start
afresh. The refusal gives the query's own depth. `--max-expression-depth N` raises the limit to N, any whole number from 1; libzpq takes
it as the `max_expression_depth` option of `zpq_open`, and the service and the Lambda as the operator's `ZPQ_MAX_EXPRESSION_DEPTH`,
never as a request field (a request that named it could raise its own admission limit); the WASM build keeps the default. It lengthens
only a constant chain on the value side of a `WHERE` or join `ON` comparison (which zpq folds to a literal). Parentheses, calls, CASE, subqueries, CTEs, derived tables and parenthesized set operations are held to what the parser reads (1000 levels, `QueryTooDeep`, exit 2) and to the thread's stack
whatever N is, so raising it cannot overflow a stack, where DuckDB's setting can; the refusal of a nesting says so and names no flag.
A long chain is bounded by memory: its text and its tree are drawn from the query's `--max-memory` as it is parsed, and past that it is
refused with the memory diagnostic before the tree is built. Every entry names that budget: the CLI's `--max-memory` (the available memory when it names none), the request's
`max_memory` in libzpq and the service, and the request's `max_memory` in the browser build; the unit tests' own two-argument entries alone
name none, and a parse there is unbounded. A CTE's or a derived table's outer query and a set operation's trailing clauses are the user's own
text, and are held to both the limit and the budget before the first stage runs.
Remaining limits are not raised by `--max-expression-depth`: every other computed expression—in `SELECT`, `GROUP BY`, `ORDER BY`, `QUALIFY` (even a constant chain such as `SELECT 1 + 1 + ...`), and any non-constant expression in `WHERE` or `CASE`—remains capped at 33 levels in the binder (`ExpressionTooDeep`, exit 2; 32 operators answer, 33 refuse); `--filter` and `HAVING` grouping parentheses cap at 33 levels (`FilterTooDeep`, exit 2), while SQL `WHERE` grouping counts against the binder's predicate-node budget (3 per group level, up to 99 bound nodes; `FilterTooDeep`, exit 2); arithmetic over aggregates caps at 33 levels (`PostAggregateTooDeep`, exit 2); default unaliased column-name printing caps at 64 levels (`SelectAliasRequired`, exit 2; add an `AS` alias); joins cap at 64 tables (`JoinTooManyTables`, exit 1); and grouping sets cap at 64 (`GroupingSetsTooMany`, exit 2). `a // b // c` is written as nested calls and so is
refused as nesting, well below the limit. Past 1000, results are checked against DuckDB with its limit and stack raised, against
PostgreSQL 16 and against exact arithmetic.

**More scalar functions.** A column of the query's one table may be written `t.g` (its alias, else the file's own name).
`epoch(t)` (also `date_part('epoch', t)` and `EXTRACT(epoch FROM t)`) is a DATE's or TIMESTAMP's seconds since the epoch as a
DOUBLE, `epoch_ms`, `epoch_us` and `epoch_ns` of one count that unit as a BIGINT (milliseconds rounded half away from zero), all
NULL for an infinite time and an error where DuckDB's overflow; a TIMESTAMP WITH TIME ZONE is computed as DuckDB does, which is
not the same double as a TIMESTAMP's. `cbrt`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `degrees`, `radians` and `atan2` of
numbers are DOUBLEs through the C library, `sign(x)` is -1, 0 or 1, and `trunc(x)` rounds toward zero (a DECIMAL(p, s) to
DECIMAL(p, 0)). `ln`, `log2`, `log10`, `exp`, `sin`, `cos`, `tan` and `pow` are not offered: DuckDB's binary carries an older math
library whose results differ from a current one's in the last digit for 1 to 50 percent of inputs (and in the sign of a NaN),
so they stay unknown functions. `starts_with` (`prefix`), `ends_with` (`suffix`), `contains` and `regexp_matches(s, 'pattern'
[, 'options'])` of a text against a constant are BOOLEANs in a SELECT, an aggregate argument (`bool_or`, `count`), a GROUP BY
key, under `coalesce` and `CASE`, and in WHERE (alone, under NOT, AND, OR, and in an aggregate's FILTER). `dayname`,
`monthname` (English names), `last_day` (a DATE; an error past DuckDB's last DATE), `weekofyear`, `strpos` / `instr` (the 1-based
character position of a constant text, 0 for none; `position(needle IN s)` is its spelling), `concat_ws('sep', a, b, ...)` (NULLs
skipped; texts only), `ascii(s)` (the first code point, an INTEGER; 0 for `''`), `chr(n)` (a code point of Unicode, not a surrogate; an
INTEGER or narrower, a BIGINT being no function DuckDB has either; an error otherwise), `repeat(s, n)` (`n` a constant; `''` for
`n` of 0 or less; an error past DuckDB's longest text, 4 GiB) and `mod(a, b)` (`a % b`) match DuckDB too. A function whose second
argument must be a constant (`contains`, `strpos`, `position`, `repeat`, `regexp_matches`) refuses a column. `reverse` stays
unknown: DuckDB reverses grapheme clusters, and zpq has no Unicode segmentation table.

A computed column of a row query that has no `AS` is named as DuckDB names it: the expression printed back, every binary
operation in parentheses (`(n + 1)`, `((n * 2) + 1)`, `(-(n))`), function names in lower case and in double quotes when they
are keywords (`abs(n)`, `"year"(d)`, `"left"(s, 2)`), `coalesce` and `ifnull` as `COALESCE(...)`, a cast as `CAST(x AS
BIGINT)` (also for `x::INT`), and literals and names as written. Aggregate and GROUP BY outputs keep their own long-standing names (`sum`,
`count`, a key's text as written). A row column that DuckDB prints another way, or that zpq rewrites before it reads (`CASE`,
`//`, `EXTRACT`, `POSITION`, `TRY_CAST`, typed literals, a qualified column, a DECIMAL or sized cast) is
refused as `SelectAliasRequired` until it is given an alias (`substring(x FROM ...)` gets a default name). That is decided item by item: a rewrite in the WHERE (an ILIKE, a
`position(..)`, a `DATE '..'`) or another item's qualifier does not stop `n + 1` being named `(n + 1)`.

`COLUMNS('regex')`, `COLUMNS(*)` and `COLUMNS(* EXCLUDE (a, b))` in the SELECT list stand for the columns they name, as in DuckDB:
the select item that holds one is written once per column (the regular expression matches anywhere in the name, RE2 syntax, and
is read against the top-level columns of the table's first file), with the column's name as the item's name
(`max(COLUMNS('^l_.*date'))` is `max(l_shipdate) AS l_shipdate, ...`). One `COLUMNS` per item, in the SELECT list of a query over
one local file or glob; a pattern that matches nothing is `ColumnsNoMatch`, an EXCLUDE of a column the table lacks
`ColumnsExcludeMissing` (a trailing comma and quoted names are allowed), and a list of names, a lambda, `REPLACE` or `RENAME`,
two in one item, one in WHERE or HAVING, or a join or S3 table is `ColumnsNotSupported`; an RE2 pattern zpq does not have
(`\pL`) is `UnsupportedRegex`. An alias on the item, quoted or not, is the name of every column it expands to, so on an item that expands to more than one column it makes output names that share one, which is refused (`DuplicateOutputColumn`: zpq's output columns have distinct names, in every query; DuckDB prints them all). A `COLUMNS(` in
a comment is no call. A set operation or a grouping-set query expands each of its
queries on its own.

Window functions in the SELECT list: `row_number()`, `rank()`, `dense_rank()`, `percent_rank()`, `cume_dist()`, `ntile(n)`, `lag` / `lead(x [, n [, default]])`,
`first_value` / `last_value(x)`, `nth_value(x, n)` (`n` and `ntile`'s count are constants of at least 1) and
`sum` / `count` / `avg` / `min` / `max(x) OVER ([PARTITION BY ..] [ORDER BY ..] [frame])` (and `count(*)`), alone or inside
arithmetic, a function call or a cast, over a row query or over the output of a GROUP BY (`rank() OVER (ORDER BY sum(x) DESC)`),
with the query's own ORDER BY / LIMIT / OFFSET and a `UNION` of such queries. The frame is the default (the partition's start to the
row's last peer; the whole partition without an ORDER BY), `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW | UNBOUNDED FOLLOWING`,
or `ROWS BETWEEN` `UNBOUNDED PRECEDING | n PRECEDING | CURRENT ROW | n FOLLOWING` and `n PRECEDING | CURRENT ROW | n FOLLOWING |
UNBOUNDED FOLLOWING` (an empty frame has a NULL sum and a zero count). A `RANGE` frame may also have an offset — `n PRECEDING` / `n
FOLLOWING` written as a whole number or a decimal, or `INTERVAL ..` on a DATE or TIMESTAMP key — over exactly one ORDER BY key whose
type the offset reaches (an integer, DECIMAL, DOUBLE, DATE or TIMESTAMP; an INTERVAL needs a DATE or TIMESTAMP, and a number is
everything but a TIMESTAMP). The key and the offset add in the key's type, as DuckDB adds them: a TINYINT key with `1 FOLLOWING`
at 127 is `WindowRangeOverflow`, `200 PRECEDING` on it adds in INTEGER, a decimal offset is rounded half away from zero to the
scale the key's 38 digits leave, and a key that is NULL frames its own NULL peers (`WindowRangeKey` names an offset the key does not take, `WindowRangeOffset` a bound that reaches the wrong
way, `WindowRangeCast` a key or an offset needing more than 38 digits once both are at one scale). DuckDB's limits hold: a
DECIMAL key's bound is checked against 38 digits, an integer key with a fractional offset is cast to `DECIMAL(38, scale)`
first, a DATE's day delta stays within the days a DATE holds, and a DATE takes only an INTEGER offset (`3000000000 PRECEDING`
is a `WindowRangeKey`, as DuckDB binds no `-(DATE, BIGINT)`).
Results are DuckDB's: ranks and counts BIGINT, `percent_rank` / `cume_dist` DOUBLE, `lag` / `lead` /
`min` / `max` the argument's type, integer sums BIGINT, added exactly frame by frame (DuckDB's is a HUGEINT, which its own Parquet writer
turns into a DOUBLE; a frame past 64 bits is `WindowSumOverflow`, as zpq's plain `sum` is `AggIntTooWide`), DECIMAL sums DECIMAL(38, s)
(`WindowSumOverflow` past 38 digits; DuckDB errors on some frames that fit), averages
of integers DOUBLE, finalized as DuckDB does, sums and averages of DOUBLE or FLOAT nullable DOUBLE (widened to binary64 and
accumulated with Neumaier-compensated `F64Sum` without subtraction across whole-partition, prefix, suffix, and bounded
sliding `ROWS`/`RANGE` frames, including peer ties and `RANGE` offsets; deterministic across repeats and worker counts at a given memory setting for a given execution route, with last digits possibly
differing across memory settings, routes, or against DuckDB's segment-tree float sum, frames of only `-0.0` returning `-0.0` consistently with grouped and
scalar routes, and an intermediate-overflow order caveat where identical frame contents can return `Infinity` when summed forward vs a finite sum when summed backward, e.g. `[1e308, 1e308, -1e308]`), and averages of a DECIMAL(p, s) a nullable DECIMAL(q, s + q - p), q = min(38, p + 4):
the frame's exact sum over its count rounded once, half away from zero, as a bare `avg()` answers it (DuckDB's is a DOUBLE; a
frame whose sum passes 128 bits still averages). A window call's argument that is a bare `avg()` of a DECIMAL reads that DECIMAL, as an outer query over a CTE
does. Covered by differential checks against DuckDB 2.0 on fuzzed data (ties, NULL keys and values,
DESC / NULLS FIRST, frames past the partition's ends, one-row partitions, and RANGE offsets over TINYINT, INTEGER, BIGINT, UBIGINT,
DECIMAL, DOUBLE, DATE and TIMESTAMP keys, at the edges of a DECIMAL(38, s), a fractional offset on an integer key and a DATE's
day range) and in `sql_windows.json`.
How it runs: the query without its window calls runs as an ordinary stage (in memory when it fits under `--max-memory`,
or spilled to a scratch Parquet file); each distinct split into partitions and
peers (`PARTITION BY a ORDER BY b` and `ORDER BY a, b` sort alike and are two) is one pass (`engine/window.zig`) that sorts a view of the
rows by its keys, computes its calls, and writes the rows back in the order it read them with its columns added; the SELECT list and ORDER
BY / LIMIT read the last stage, so every output format works. Without an outer ORDER BY the rows leave in the input query's order, and a
window with no ORDER BY sees them in it (DuckDB leaves the order unspecified: it returns the rows in the order of its last sort). The pass
holds the intermediate (every column the query reads, after WHERE and GROUP BY, in its decoded lane, and a sorted view of the columns the
windows read) in memory, drawn on a ledger: past `--max-memory` it is "the query needs more memory than --max-memory allows". Ties in
an ORDER BY are in input order; DuckDB's row_number and ROWS frames over ties are unspecified, so a query that depends on them should
break its ties.
`QUALIFY <condition>` keeps the rows whose condition holds after the windows are computed: comparisons (including
unquoted `TRUE`/`FALSE` literals), AND / OR / NOT, IS [NOT] NULL,
`[NOT] LIKE`, BETWEEN and IN (including negative bounds), over window calls, the columns the query reads and arithmetic, and the aliases of select items, window or not (a column of
the table of that name is read first, then the last item of that alias, as in DuckDB; the alias stands for the item's expression wherever it
is written, inside a call or a window's argument), with or without WHERE, GROUP BY and HAVING. It goes before ORDER BY / LIMIT (after
them is DuckDB's syntax error, and refused), and the select list or the condition must hold a window call. `SELECT *` and
`SELECT * EXCLUDE (..)` may stand beside window calls, from one local table (`t.*` is refused). `ntile`'s frame is ignored by DuckDB and
refused here; `first_value` / `last_value` / `nth_value` follow the frame (the default frame's last row is the row's last peer).
Refused by name: the window functions zpq does not have (`WindowNotSupported`), a RANGE offset the key does not take
(`WindowRangeKey`), and an offset not written as a literal or written negatively (a column, `1e5`, `-1 PRECEDING`, each
`WindowNotSupported`); GROUPS frames; `EXCLUDE`; a frame DuckDB's parser refuses; DISTINCT or FILTER on a window call;
`IGNORE NULLS`; a named `WINDOW` clause; a window call in WHERE, GROUP BY or HAVING (use QUALIFY); a subquery in QUALIFY; QUALIFY
with ROLLUP, CUBE or GROUPING SETS; `SELECT DISTINCT` or `t.*` beside a window call; a window item with no alias; `lag` / `lead` defaults that do not fit the column; and a window with
typed literals, ILIKE or GROUP BY ALL in the query.

**Project** by column name, nested-aware: `events` resolves to every `events.list.element.*` leaf.

**Compute** new columns via `--select`: arithmetic on numerics with promotion (`i32 + f64 → f64`; FLOAT arithmetic in a SELECT, an aggregate argument or a GROUP BY
key is computed and answered in DOUBLE, where DuckDB's is FLOAT, rounded at each step), string concat (`||`),
`coalesce(a, b, ...)` over any expressions, `nullif(col, literal)` (NULL where the column equals the literal; a CASE, so
a column and a literal) and `abs(x)` of an integer, DOUBLE or DECIMAL expression (the magnitude in the argument's type:
the minimum of an integer column's SQL type, `abs(-2147483648)` of an INTEGER, is an overflow error, as DuckDB's),
`CAST(x AS TINYINT | SMALLINT | INTEGER | BIGINT | DOUBLE | DECIMAL(p, s))` and `x::TYPE` of a number (a DECIMAL
rounds half away from zero to an integer or to fewer places, a DOUBLE half to even to an integer and as `round(x * 10^s)`
to a DECIMAL; a value that does not fit stops the query with a conversion error, as DuckDB does, but only in rows that
are read and not NULL; the result is written as INT64 for every integer type), `TRY_CAST(x AS type)` of every cast
here (NULL where `CAST` would stop the query, so the result can be NULL), a text read as TINYINT, SMALLINT, INTEGER, BIGINT or DOUBLE by `CAST` or
`TRY_CAST` exactly as DuckDB reads it (surrounding whitespace, one `+`, `0x` and `0b` integers, a `_` between digits, a
decimal point and an exponent in an integer, rounded half away from zero; `inf`, `infinity` and `nan` in any case; text
that is no such number is `ConversionInvalid`, NULL for `TRY_CAST`; a text column to DECIMAL, DATE or TIMESTAMP is refused
by name, a constant text to DATE or TIMESTAMP is the value it spells),
`CAST(x AS VARCHAR)` (also `TEXT`, `STRING`, `VARCHAR(n)` and `x::VARCHAR`; over a UBIGINT column, only `CAST` and
`TRY_CAST` to `DECIMAL(p, s)` are supported, and other casts and functions are refused) of an integer, BOOLEAN, DECIMAL (at its scale),
DOUBLE, FLOAT column, DATE, TIME, TIMESTAMP or BLOB as DuckDB 2.0 prints it (a DOUBLE by its shortest round-trip digits, fixed from
`0.0001` to `1000000000000000.0` and `1e+16` beyond, `nan`, `inf`, `-0.0`; a FLOAT the way DuckDB's formatter settles on
its digits, which is not always the shortest; a year before 1 as `0001-12-31 (BC)`; a TIME or TIMESTAMP with its fraction cut of
trailing zeros in the unit's own 3, 6 or 9 digits, a UTC-adjusted one with `+00`), in a SELECT, an aggregate argument or a
GROUP BY key (a NaN prints with its sign, `-nan` as well as `nan`, and `-x` of a DOUBLE flips the sign bit, a zero's and a
NaN's too; a TIMESTAMP_MS whose microseconds overflow is a conversion error, as in DuckDB, where ±9223372036854775807 milliseconds are the infinite timestamps); an expression computed from a FLOAT, which DuckDB evaluates in single precision, is refused by name,
`CAST(t AS DATE)` and
`CAST(x AS TIMESTAMP)` (also `::` and `DATETIME`) between a DATE and a TIMESTAMP of any unit (a time's day is its floor,
before 1970 too; a TIMESTAMP_NS reaches microseconds to the nearest, a tie away from zero, in `date_trunc` and
a cast, and by flooring in `date_part` and `epoch_us`; a DATE past the TIMESTAMP range and a TIMESTAMP_MS past the
range of microseconds (as a DATE too) are conversion errors; a UTC-adjusted value is read
in UTC, as the date parts read it, so DuckDB's answer differs under another session time zone; a UTC-adjusted
TIMESTAMP_NS, which DuckDB keeps as a type of its own, casts to a DATE from its nanosecond and has no `date_trunc`,
`date_part`, `date_diff` or cast to TIMESTAMP here: those are refused by name). Parquet INT96 uses the floor of its
exact nanoseconds for calendar date boundaries and conversion to microseconds. CASE, IF, NULLIF and COALESCE
(including IFNULL) return an exact nanosecond TIMESTAMP when choosing an INT96 value. The same type carries through
grouping, CTEs, set operations, window value functions and Parquet output. Writing an INT64 nanosecond
timestamp outside its range raises `Int96OutOfRange`. Direct comparisons, `min` and `max`
retain the exact nanoseconds, including timestamps outside the INT64 nanosecond range. `floor`, `ceil`/`ceiling`, `sqrt` and
`round(x [, n])` of a number (a DECIMAL floors and ceils to DECIMAL(p, 0) and rounds half away from zero, in the
precision DuckDB gives it; an integer or a DOUBLE floors and ceils to a DOUBLE; `sqrt` is a DOUBLE and NaN below zero;
`n` is a constant, and an integer is not rounded to tens or up), `least` and `greatest` over numbers, text/BLOBs, or over dates and times of one type (NULLs skipped,
NULL where all are, NaN above every number), `year`, `quarter`, `month`, `week`, `day`/`dayofmonth`, `hour`, `minute`,
`second`, `dayofweek`, `isodow` and `dayofyear` of a date or timestamp (spellings of `date_part`; every part of an
infinite date or time is NULL, and its `date_trunc` is that infinity, as in DuckDB), `ifnull(a, b)` (a
two-argument `coalesce`), `strlen(s)` (bytes; NULL for NULL), the string functions `length`,
`substring`/`substr` (also `substring(x FROM a [FOR b])`), `left`, `right`, `upper`/`lower`, `trim`/`ltrim`/`rtrim`
(spaces), `replace`, `lpad`/`rpad` and `concat(a, b, ...)` (a NULL is the empty text, unlike `||`; the arguments must be
text), and searched `CASE WHEN cond THEN v ...
[ELSE v] END`, parens, bare `TRUE`/`FALSE`/`NULL` literals, unary plus (`+x` on numbers; refused on BOOLEAN, text, date,
and timestamp), and unary minus. A CASE evaluates a branch only on the rows that take it, and coalesce an argument
only on the rows every earlier one left NULL, so a fault where no row needs the value is no error; the simple form
`CASE c WHEN v ...` is the searched form `WHEN c = v` for a column and literals. DECIMAL arithmetic is exact (see below).
Integer arithmetic is typed and checked as DuckDB does: `+`, `-`, `*`, `%` and `//` of two integers are of the type
DuckDB resolves for the pair (`SMALLINT + TINYINT` is a SMALLINT; a literal takes the other operand's type when it
fits, so `tinyint_col + 0` is a TINYINT), and a result outside that type is an overflow error, in rows that are read
and not NULL. The one exception is `sum(x + c)`, `sum(c + x)` and `sum(x - c)` of a column of up to 32 bits and an
integer literal of at most 2^62: it is the exact sum, even where `x + c` alone would not fit. `%` takes the sign of the dividend; `//` truncates toward zero; `/` of two integers is a DOUBLE division
(`7 / 2` is 3.5; use `//` for integer division). A zero divisor of `%` or `//` of integers or
exact DECIMALs is an error, and so is the minimum of a signed type over -1; a DOUBLE `%` is C's `fmod` (`x % 0` and `inf % x` are `-nan` on every host, as DuckDB prints them on x86_64 Linux), and
`//` of anything but two integers is `/` with a zero-divisor error. `%` of DECIMALs follows its result type: exact DECIMAL (larger
integer part and larger scale) raises on a zero divisor, while a pair whose result passes 38 digits widens to DOUBLE and gives `-nan` on zero. `%` and `//` over aggregates are refused by name
in HAVING and ORDER BY (`PostAggNotSupported`); a SELECT item takes them. A SQL WHERE predicate takes them and matches DuckDB; only the `--filter` flag refuses them. The string functions count and cut text in characters (UTF-8 code points, as DuckDB does: a combining mark is a
character); `upper` and `lower` map one code point to one with DuckDB's own table, so `ß` upper-cases to `ẞ` and
there is no final-sigma form. Their other arguments are constants (a column there is refused; an empty `lpad`/`rpad`
pad is an error only where padding is needed, as in DuckDB). `split_part(s, sep, n)` takes the `n`th field (1-based, a
negative `n` from the end, an empty `sep` splitting into characters, `''` where there is none) and
`make_date(year, month, day)` (any integers; a month or day the calendar has not, or a date past DuckDB's DATE, is an
error) and `date_diff(part, start, end)` / `datediff` (BIGINT boundaries of the unit between two dates or timestamps:
a month between 01-31 and 02-01, a week the day count over 7 truncated, a TIMESTAMP_NS rounded to microseconds first,
NULL for an infinite time; DuckDB keeps UTC-adjusted microseconds, nanoseconds and UTC-adjusted nanoseconds apart, so
a pair of two of them is refused, and any UTC-adjusted nanosecond argument; `year` to `microsecond` plus `decade`, `century` and `millennium`, a constant) are the date
functions beside them, as is `strftime(t, format)` of a DATE or TIMESTAMP (the format a constant of DuckDB's
specifiers: `%Y %y %m %d %H %I %M %S %j` and their `%-` unpadded forms, `%f %g %n %p %a %A %b %B %h %w %u %U %W %V %G
%Z %z %c %x %X %T %%`; years print four digits from 0000 to 9999 and as many as they have beyond; infinite times print
`infinity`; `%Z` is empty for a TIMESTAMP and `UTC` for one with a time zone, which is read in UTC; an empty or unknown
format, such as `%e`, and a TIMESTAMP_NS argument from an INT64 column are refused). For INT96, `%n` prints all nine fractional digits and
`extract(nanosecond FROM t)` counts nanoseconds within the minute for INT96 and unadjusted TIMESTAMP_NS. Other supported functions include
`regexp_extract(s, pattern [, group [, options]])` one group of the first match (`''` where there is none, group 0 the
whole match, groups 0 to 9, DuckDB's option letters; the form with a list of group names is refused), the pattern, group
and separator being constants. `trim`, `ltrim` and `rtrim` strip Unicode's space
separators (U+0020, U+00A0, U+1680, U+2000 to U+200A, U+202F, U+205F, U+3000), not tabs or line breaks, as DuckDB's do.
`date_trunc` takes the parts microsecond, millisecond, second, minute, hour, day, week, month, quarter and year;
`decade`, `century` and `millennium` are refused ("unsupported part") though `date_diff` takes them. Where zpq is exact and
DuckDB 2.0.1 is not: `year(t)` of a TIMESTAMP_NS within 500 ns below a year's start is the year before (DuckDB's
`year()` rounds up, its `date_part('year', t)` agrees with zpq), and `epoch_ms` of a TIMESTAMP_NS answers where DuckDB
raises an error.
A TIME in CASE, `coalesce`, `least` and `greatest` stays a TIME; milliseconds beside microseconds give microseconds,
and nanoseconds (DuckDB's TIME_NS) mix with neither, as in DuckDB. Comparisons, `IN` and `BETWEEN` between TIMEs of
different units widen to the finer unit (milliseconds to microseconds, or either to nanoseconds). Arithmetic, `sum` and
a cast to anything but VARCHAR are refused, as in DuckDB; so are the date parts, `epoch`, `avg` and `median` of a TIME,
which DuckDB answers. Arrow has no UTC-adjusted flag for TIME, so a UTC-adjusted TIME exports its ticks as Arrow `time32`/`time64`.
An unannotated `BYTE_ARRAY` (BLOB) stays unannotated through expressions (including CASE, `coalesce`, `least`, `greatest`,
text functions, `||` and `string_agg`, so unannotated text files keep answering without writing invalid UTF-8); `CAST(b AS VARCHAR)`
formats non-printable bytes and `"`, `'` and `\` as `\xHH`, and `decode(b)` checks UTF-8 and returns VARCHAR.
A UUID (`FIXED_LEN_BYTE_ARRAY(16)` with the UUID annotation) stays a UUID through CASE, `coalesce`, `least`, `greatest`,
`min`, `max`, `GROUP BY`, `DISTINCT`, `ORDER BY`, joins and windows; `CAST(u AS VARCHAR)` formats lowercase canonical
`8-4-4-4-12` text, and text functions, `||`, `decode`, `string_agg`, `LIKE` and mixing UUID with another type are refused
by name. Unannotated `FIXED_LEN_BYTE_ARRAY(n)` keeps its fixed width when all branches share `n`, widens to unannotated
`BYTE_ARRAY` (BLOB) when mixed or passed through text functions, formats via `\xHH` in `CAST(... AS VARCHAR)` and takes `decode()`.
An `INTERVAL` column (`FIXED_LEN_BYTE_ARRAY(12)` with the INTERVAL annotation) can be selected (`SELECT *`, bare column, `LIMIT`, or carried through a join), counted (`count(iv)`, `count(*)`), and tested for NULL (`IS NULL`, `IS NOT NULL`); comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, `LIKE`), `ORDER BY`, `GROUP BY`, `DISTINCT`, join keys, windows, aggregates other than `count`, and expressions (`CASE`, `coalesce`, `least`, `greatest`, `nullif`, `CAST`, functions, operators) over an `INTERVAL` column are refused by name (`TypeMismatch`, `JoinIntervalUse`, `JoinKeyType`, or `WindowColumnType`).
A computed date or time (`make_date`, the casts, `date_trunc`, `epoch_ms`, `coalesce` of timestamps) is the DATE, TIME or
TIMESTAMP a column of it would be, in its unit and time zone, wherever it leaves: a Parquet type, CSV text, a group key,
a `min` or `max`; JSON and JSONL print the stored integer, as for a column. Each distinct text is computed once, a dictionary-coded
column once per entry. A DOUBLE column and a DECIMAL default (`coalesce(d, 0.0)`) coalesce to DOUBLE, as in DuckDB.
With INT96, conditional branches accept a DATE or a timestamp without a time zone and convert it to exact nanoseconds.
Otherwise, `coalesce` of dates and times of different kinds (a DATE and a TIMESTAMP, two units, UTC-adjusted and not, a time and a
number) is refused by name: DuckDB converts them to a common type, and answering their ticks as they are would mix
clocks. `make_date(y, m, d)` is NULL where any of its three arguments is, a literal year included.
A DECIMAL used as a DOUBLE (an operand of `/`, of a DOUBLE `%` when the DECIMAL remainder would need more than 38
digits, a `CAST AS DOUBLE`) converts to the nearest double, as DuckDB's cast does, for any scale. A block comment nests
(`/* a /* b */ c */` is one comment) and one that is never closed is an error, as in DuckDB; comments are blanked before
any other reading of the query.

**Aggregate** with `sum / count / min / max / avg / avg_state`, `bool_or` and `bool_and` of a BOOLEAN (`max` and `min`
of it: true if any, false unless all, NULL over no values), `var_samp` / `variance`, `var_pop`, `stddev_samp` /
`stddev` and `stddev_pop` of a number (a DOUBLE whatever the argument; a DECIMAL reads as its nearest double; the sample
forms are NULL below two values and the population forms 0 for one; Welford's mean and squared deviations as DuckDB
folds them, so one row group is bit for bit DuckDB's. Row groups combine pairwise in file order, the same at every `-j`;
DuckDB itself varies in the last digits with its thread count and between runs, and zpq's answer is always one it gives.
`DISTINCT`, and a date, BOOLEAN or text argument, are refused), `arg_max(arg, val)` and `arg_min(arg, val)` (also `max_by`,
`min_by`, `argmax`, `argmin`: the `arg` of the row with the greatest or least `val`, rows with a NULL in either ignored,
NULL over none; the first such row of the scan on a tie, the same at every `-j`, where DuckDB's own tie varies with its
threads; `arg` an integer, date or time, DOUBLE or FLOAT, or text, answered in its own type, `val` any of those or a
DECIMAL (compared exactly), a DOUBLE with NaN greatest; a DECIMAL `arg`, a BOOLEAN on either side, an unsigned 64-bit
`arg`, the `n` form and `DISTINCT` are refused), `string_agg(text [, sep])` (also `group_concat` and
`listagg`: the non-NULL values in file, row-group and row order, joined by a constant separator, `,` by default; NULL
over none; empty texts count. The order is the scan order, the same at every `-j` unless `--unordered`; DuckDB's own
varies with its threads. A text argument only; the other types, a non-constant separator and `DISTINCT` are refused. The
texts are held in memory, with four bytes each, against `--max-memory`), `median(x)` and `quantile_cont(x, q)` of an integer or DOUBLE
(a DOUBLE; NULLs skipped, NULL over none; the values sorted with NaN last and the position `(n - 1) * q` interpolated
exactly as DuckDB's x86-64 build does, so the answer is its own bit for bit and the same at every `-j`; the quantile is
a constant from 0 to 1. A FLOAT (a column, or an expression that reads one), DECIMAL, date, BOOLEAN or text argument, a negative or non-constant quantile, and
`DISTINCT` are refused by name. The values are held in memory, 8 bytes each, against `--max-memory`), `approx_count_distinct(col)` (DuckDB's HyperLogLog
register for register, so the estimate is DuckDB's own and the same at every `-j`; a BIGINT, 0 over no values; a bare
column of an integer, DECIMAL, DOUBLE/FLOAT, DATE, timestamp of any unit (a millisecond one hashes as the microsecond TIMESTAMP DuckDB reads it as), BOOLEAN or text type: an expression, a TIME,
UUID or INTERVAL column and an INT96 timestamp are refused, as DuckDB hashes them at a width zpq does not read; each
group's sketch is 1 KB, held against `--max-memory`), conditional `agg(...) FILTER (WHERE ...)`, and
`GROUP BY`. In SQL, GROUP BY keys may be expressions (bound by value, not spelling), SELECT positions or aliases (a
column of the name wins, as in DuckDB); `HAVING` compares aggregates or keys with literals, or with one another,
in the types `WHERE` does: a date or time only with one of its own type and unit, a TIMESTAMP literal with any unit (only
TRUE keeps a group; without GROUP BY the one group may be dropped); ORDER BY may rank by aggregates or keys the SELECT
list lacks, or by an expression of the keys (`GROUP BY k ORDER BY k * 2`: one more key, which cannot change the groups).
A SELECT item beside aggregates or under GROUP BY may be a literal, or any expression a plain SELECT computes over grouping
keys (columns or expressions), literals and aggregates: `'x' AS kind`, `a / 2` and `coalesce(s, '?')` beside `GROUP BY a, s`,
`upper(substr(s, 1, 1))` beside `GROUP BY substr(s, 1, 1)`, `CASE WHEN sum(v) > 100 THEN a END`, `sqrt(sum(v))`,
and under ROLLUP `grouping(a) + 1`. HAVING may compute from keys (`HAVING upper(s) = 'AB'`), and ORDER BY may use any of these. Such a query
runs as two stages, the groups and then the items over them, and takes a plain SELECT's types and names; ORDER BY with its
LIMIT runs with the groups where each of its terms is a key, an aggregate or an alias of one. A column that is neither grouped
nor aggregated is refused by name (`ColumnMustBeGrouped`). A comparison or other condition as an item of its own
(`a > 1 AS big`) is refused as it is in a plain SELECT.

A SELECT item over aggregates alone, a HAVING comparison or an ORDER BY term may be an arithmetic expression over them: `+ - * /`, unary minus,
`round(x [, n])`, `abs(x)` and `nullif(x, y)` over aggregate calls and number literals (`sum(a) / sum(b)`, `100 * sum(CASE ...) / sum(...)`,
`round(avg(x), 2)`, `HAVING sum(a) > avg(a) * 1000`, `ORDER BY sum(a) / count(*) DESC`). Each is evaluated once per
group after aggregation, never per input row, and typed as DuckDB types it: `+ - *` stay exact over integers and
DECIMALs (a DECIMAL result of at most 38 digits, else an error), `/` is DOUBLE (a zero divisor gives an infinity or
NaN), anything with a DOUBLE is DOUBLE, NULL propagates, `round` goes half away from zero (a non-finite input stays
as it is; a DECIMAL rounds to the same precision, one digit wider for a whole number rounded to tens and up, and a
result past 38 digits is an overflow error), and an AVG of a DECIMAL reads as the DECIMAL a bare AVG answers (below), the same
value in every clause, expression, CTE, window and `-o` file, so `round(avg(x), 2)` rounds that DECIMAL, `avg(x) * 3` follows
DECIMAL's types and overflow rules, and `avg(x) / 2` is DOUBLE as any `/` is (an AVG of anything else is a DOUBLE of its exact sum and count).
An overflow or a product with too many fractional digits names the cast to ask for: `avg(CAST(x AS DOUBLE))` or a DECIMAL
of fewer digits. Integer results are checked in the SQL type DuckDB gives the operation, not in 128
bits: COUNT is BIGINT, SUM HUGEINT, MIN and MAX their column's own type, a literal takes the other operand's type when
its value fits it, and a result outside the type is an overflow error (`count(*) + 9223372036854775807`,
`max(int32_col) + 2147483647`, `max(tinyint_col) + max(tinyint_col)`); a product of two DECIMALs that each fit 18 digits
keeps 18, with an overflow error past 10^18, as DuckDB's does. Arithmetic on the MIN or MAX of an expression or of a
FLOAT column is refused (`PostAggTypeUnknown`): its SQL type is not one zpq resolves. In HAVING and ORDER BY the rest (`%`,
`||`, other functions, CASE, a string in the expression) is refused by name (`PostAggNotSupported`), and a column beside
an aggregate in one is refused (`ColumnMustBeGrouped`) as it always was. A HAVING term is evaluated only for the groups
it keeps, and a SELECT item before the ranking reads it. `SELECT DISTINCT a, b`
is `GROUP BY a, b` (NULLs one group), `GROUP BY ALL` groups by the SELECT items that are no aggregate (a constant is no key
of its own: constants alone keep one row per input row, and a constant beside only aggregates is refused by name), and `ORDER BY`
takes `NULLS FIRST` or `NULLS LAST`, NULLs last by default in either direction as in DuckDB. `DISTINCT` with an aggregate,
a GROUP BY or `*`, and `DISTINCT ON`, are refused by name. Plain
rows take `ORDER BY` columns with a `LIMIT`, keeping the first rows by those keys, ties by input position.
As in SQL, `sum / min / max / avg` over no non-null values are NULL (JSON `null`, a null cell in `-o` parquet;
avg_state's pair becomes `{"sum": null, "count": 0}`) while `count` is 0.
`avg(x)` is the mean, one value in every format: DOUBLE for integer and floating `x` (the sum, its integers summed
exactly, divided once by the count), DECIMAL for a DECIMAL `x` (below). `avg_state(x)` is the same average as mergeable
state for fan-out: `{"sum": .., "count": ..}` in JSON and NDJSON, `<name>__sum` and `<name>__count` columns in CSV,
Parquet, and Arrow (a DOUBLE or exact DECIMAL(38, s) sum, a non-null INT64 count). Merging per-file answers with
`sum(<name>__sum) / sum(<name>__count)` is exact for DECIMAL, and for integers as long as each per-file sum fits in a
DOUBLE exactly (up to 2^53); past 2^53, merge `sum(x)` and `count(x)` instead, which are exact. You cannot average
means. Within one query, a double avg is the avg_state sum over its count, bit for bit, and a DECIMAL avg is the
avg_state sum over its count rounded once to the DECIMAL type (below).
`-o out.parquet` writes the result as parquet: one row, or one row per group with the same columns and values as the
JSON (avg_state as `<name>__sum` / `<name>__count`), with one difference: the Parquet column of an integer `sum` is an
INT64, so a sum past the INT64 range (`sum` of BIGINT or UBIGINT values that add past 9223372036854775807) prints in
JSON and CSV but fails under `-o`, `--format arrow`, and inside a CTE, with `AggIntTooWide` (exit 1); use
`SUM(CAST(x AS DECIMAL(38,0)))` for a wider typed result.
`count(*)` is answered straight from row-group metadata; `min / max / sum` are computed by decoding the data unless you
opt into trusting file statistics — see [Statistics: trust is opt-in](statistics-trust.md). `--max-memory`
is a ceiling on what an aggregate or a write holds at once: one budget (`src/core/memory.zig`) that the GROUP BY tables,
decoded row groups, a local reader's read-ahead, the merge, the answer and its encoding, and a write's encoded output in
flight all draw from before they allocate, whatever `-j` is. A fixed slack sits outside it: the binary, thread stacks,
the mapped input, each worker's first 2 MiB of decode memory, each worker's codec state (about 0.1 MiB reading; writing,
0.2 MiB more for snappy, 0.1 MiB for gzip, 1.3 MiB for zstd, or 3.5 MiB for zstd with `--compress-priority speed`),
16 MiB for a GROUP BY's merge and answer past its tables, and a 32 MiB budget of its own for one decode, a refused
query's last retry or a write's row group sliced on its writer. A query the budget refuses runs again on narrower paths
(fast paths off, partitions, one worker, then small slices) and, if none fits, fails with an error rather than taking
more memory. It also bounds a query's working memory on every path (aggregate, print, write, byte copy), over S3 and
locally alike, so a scan larger than memory completes:
- **Fetched bytes:** S3 inputs past a quarter of it (between 64 MiB and 1 GiB; `ZPQ_S3_WINDOW_KIB` sets it) are
  fetched just ahead of the readers and released behind them (Linux; elsewhere still up front). A print with
  `--limit` fetches row group by row group and stops once it has its rows.
- **Decoded rows:** half of it is for decoded row groups, shared by the workers. A row group too big for a worker's
  share is decoded, filtered and aggregated, printed or written a slice of rows at a time, holding one page per
  column beside the slice; a slice the budget refuses is decoded again at half its rows. Slicing never changes what a
  write writes (see "Output layout" below). A row group that cannot be sliced (a nested column) and does not fit is
  refused (`RowGroupTooLarge`) before anything is decoded, rather than run out of memory.
- **Output:** a write holds at most a quarter of it encoded and waiting. A row group whose rewrite could take more (a
  codec that expands, such as `--codec uncompressed`, or one written in slices) goes straight to the output in its
  turn, a page or a slice at a time; S3 uploads keep at most an eighth of it in flight.

It is a working budget, not a hard cap: the binary, page buffers and output in flight come on top. Aggregation state,
DISTINCT sets and string arenas draw from it; a query that does not fit retries narrower paths or refuses cleanly.
For a hard ceiling, run zpq under a
cgroup `memory.max` or `ulimit -v`. Scans, filters, printed rows, writes, S3 streaming and low- to
medium-cardinality aggregation stay within the budget. Its default
(`src/core/system.zig`) is three quarters of the memory size on Lambda; on Linux, 80% of available memory, but at
least 40 MiB, and no more than three quarters of a cgroup v2 `memory.max`; on macOS, half of physical memory; and
512 MiB where none of these
can be read. Give it as bytes, or as a number (fractions allowed) followed by `K`, `M`, `G` or `T`, with or without a
`B`, in any case, all powers of 1024: `--max-memory 2GB`, `--max-memory 1.5g`, `--max-memory 1073741824`. A space,
an exponent (`1e9`) or a `MiB` spelling is refused (exit 2).

Diagnostic path and cache layout overrides are documented in [execution overrides](execution_knobs.md).

Add `--explain` to an aggregate query to print its plan as one JSON object and exit before scanning. It accepts SQL
`--query` and the `--aggregate` / `--group-by` flags, and reports the chosen grouping strategy, the reasons for it,
the column passes, conditional fallbacks and upper bounds on the number of distinct keys, without reading data
pages. Locally it may read dictionary pages to tighten those bounds; over S3 it reads only footers. Every strategy
is exact, and memory estimates stay estimates: execution enforces the budget. `ZPQ_NDV_UNION=0` turns off the
optional dictionary-union probe, and `ZPQ_PARTAGG=1` forces an eligible plain GROUP BY through shared tables.

**DECIMAL is exact.** DECIMAL columns, and numeric literals with a decimal point (`0.05` is DECIMAL(3,2), as in SQL),
compute in scaled 128-bit integers, never through a double. Result types follow Trino's (Athena's) rules: `a + b` /
`a - b` take the larger scale and one more integer digit, both sides first brought to their common type (the larger
scale, every integer digit either side has, at most 38 digits; a value that does not fit it is an error, as the cast
is there), `a * b` adds scales and precisions (capped at 38 digits), an integer operand counts as DECIMAL(10,0) or
DECIMAL(19,0), and a DOUBLE operand gives DOUBLE. Two places follow DuckDB instead: `/` gives DOUBLE, and an `avg`'s
sum may pass 38 digits. DuckDB agrees on every scale but keeps some results at 18 digits where Trino and zpq widen
(the product of two DECIMAL(15,2) is DECIMAL(18,4) in DuckDB, DECIMAL(30,4) here); values are the same where DuckDB's fit. Past 18 digits DuckDB raises an overflow and zpq answers
(`d9 * d15` per row).
`sum` is DECIMAL(38, s); `min` / `max` keep the column's type. `avg` over DECIMAL(p, s) is DECIMAL(q, s + q - p) with
q = min(38, p + 4): up to four more fractional digits and never fewer integer digits, so DataFusion's (p + 4, s + 4)
for p <= 34, the input's own type at p = 38 as in Trino, and DECIMAL(38, 37) for DECIMAL(36, 35). The mean is exact,
divided from the exact sum and rounded half away from zero once, so it always fits (it is never larger than the
largest value), and that rounded value is what every consumer reads: a comparison, an ORDER BY, a join key, a window, a
CTE and a `-o` file see the same DECIMAL. A singleton group's mean is its value. Means that round alike are equal: over
DECIMAL(4, 0), 1/200 and 1/201 both are 0.0050, and `HAVING avg(x) = 0.005` keeps both. A DECIMAL(38, s) has no digits
to spare, so the mean of 0 and 1 over DECIMAL(38, 0) is 1, as it is for an `avg` over a `sum`; to keep more digits,
average a DOUBLE (`avg(CAST(x AS DOUBLE))`) or a narrower DECIMAL. The JSON prints every digit of the scale
(`3344516955134.66`) and `-o` writes DECIMAL columns.
avg_state's sum is exact at any width in JSON, but `-o`'s `__sum` column is DECIMAL(38, s), so an avg_state whose sum
passes 38 digits answers in JSON and errors with `-o`; avg itself never does. A value that needs more than its type's
digits stops the query with an error rather than wrapping or rounding, but only in rows the filter keeps. Filters
compare a DECIMAL column with a literal exactly, at the column's scale. Arithmetic over a NULL is NULL, for every type,
as in SQL: `x * 2` is NULL where `x` is, aggregates skip it, and a NULL row raises no overflow or division by zero.

**Arrow IPC output** (`--format arrow`): streams query results as uncompressed Arrow IPC record batches (up to 65,536 rows per batch) to stdout or a local `-o` file over the same flat column types as `libzpq`'s Arrow C stream (nullable integers, floats, `decimal128`, temporal types, UTF-8, and binary); repeated `LIST`/`MAP` leaves, `DECIMAL` precision above 38, and unsupported types refuse before writing. See [output-format.md](output-format.md).

**Parquet version.** `--parquet-version v1|v2` chooses a value-encoding profile; v2 is the default.
v2 writes a version 2 footer, V1 data pages, PLAIN dictionary pages and RLE_DICTIONARY dictionary data pages;
it uses DELTA encodings where selected. v1 writes a version 1 footer and V1 data pages, with PLAIN or
PLAIN_DICTIONARY values and no DELTA or RLE_DICTIONARY. v1 is DuckDB-V1-like, not a strict Parquet 1.0 file:
codecs, logical annotations and optional metadata are independent. Untouched copied chunks keep their input
pages and encodings, regardless of the requested footer version. JSON requests use `"parquet_version": "v1"` or `"v2"`.

**Write** with SNAPPY / ZSTD / GZIP / LZ4_RAW / UNCOMPRESSED output (`--codec lz4` means LZ4_RAW; zpq never compresses
to the deprecated LZ4 codec, though a plain copy keeps an LZ4 chunk as it is); RLE_DICTIONARY for low-cardinality byte
arrays (a quarter or fewer distinct, and a dictionary within a quarter of the values' bytes, at least 1 MiB and at most one page); DELTA_BINARY_PACKED
or PLAIN for INT32 / INT64, whichever is smaller on a compressed first-page sample; other strings PLAIN, unless a sample of the chunk's first page, compressed with the chosen codec, shows
DELTA_BYTE_ARRAY at half PLAIN's size or less, or DELTA_LENGTH_BYTE_ARRAY smaller at all (FIXED_LEN_BYTE_ARRAY has no
DELTA_LENGTH_BYTE_ARRAY).
DECIMAL columns re-encode losslessly: INT32 / INT64 / FIXED_LEN_BYTE_ARRAY backings carry the unscaled integer, never
a DOUBLE. Direct projection copies preserve page indexes; re-encoded chunks get their own.

**Output layout.** A write that re-encodes (a filter, `--select` or a computed column) cuts its row groups from the
rows it writes, in order, not from the input's row groups: one closes once it holds `--row-group-size` rows (default
131,072) or its values take `--row-group-bytes` (default 64 MiB) at their PLAIN size, a fixed-width value its
width and a byte array 4 bytes plus its length. Each column chunk is split into data pages targeting 1 MiB of
values or 20,000 rows. Dictionary pages can hold more rows within their encoded-index and decoded-value byte budgets;
string pages also retain their string-byte budget. Each chunk gets a page index (ColumnIndex and OffsetIndex, written
after the row groups, column by column). The bytes written depend only on the inputs and the options: the same file at every `-j`, on every machine.
An explicit `--max-memory` caps row groups at a sixteenth of it, so there the file can depend on that value (never
on `-j`). Holding a row group's decoded rows until it is encoded is the write's largest fixed cost: with the default
budget a machine needs a few times `--row-group-bytes` of memory, or an explicit `--max-memory`.
Plain copies coalesce consecutive small source row groups without decoding values. A merged group takes source
groups while it stays within the row target and the byte target, counted as the source chunks' encoded
`total_uncompressed_size` (pages plus headers). This encoded accounting differs from the reencoder's PLAIN value
accounting above. A source group already at target, or one its neighbours can't join within it (DuckDB's
122,880-row groups), copies whole. Dictionary entries are interned
and only nonidentity dictionary index streams are remapped; existing PLAIN, DELTA and BYTE_STREAM_SPLIT pages stay
encoded. The explicit memory limit applies the same one-sixteenth byte cap as reencoding, using encoded bytes here.
Different codecs, unsupported chunk shapes, dictionary-page overflow or insufficient merge working memory can end
a run early; the whole-group copy remains available. Compatible carried Bloom filters are unioned; incomplete or
incompatible coverage is omitted. Copies create or rebuild filters only for explicit `--bloom-filter` requests,
while the encoded pages remain unchanged. Floating-point and INT96 chunk bounds are omitted conservatively when
merging; floating-point page indexes retain source bounds with unordered boundaries and unknown NaN counts.
Set `--row-group-size 1` for copy-only grouping. Codec-changing copies and row groups a filter's
statistics prove fully matching retain their source grouping. Computed
columns are evaluated only for the rows the filter keeps.

**Copies share blocks.** A copied run of input bytes (a whole row group, or one projected column chunk) is placed at
the same offset modulo 4 KiB as in its input, after up to 4,095 zero bytes no footer offset points at, whenever the
run holds at least one whole 4 KiB block; a run that holds none goes where it is. When the output is a local file
zpq made on the inputs' filesystem and that filesystem shares blocks (btrfs, XFS with reflink, ZFS block cloning, an
NFS 4.2 or SMB server that clones), which zpq asks it by cloning one block into the still-empty output, each run goes
by `copy_file_range`: its whole blocks are shared with the input instead of written, in almost no time and no new
space, and a plain copy maps its inputs rather than reading them ahead. Anywhere else (ext4, another filesystem, a
pipe, stdout, S3) the runs are read and written as before, the same bytes. `ZPQ_SHARE_BLOCKS=0` turns the sharing off.
The layout is a fixed 4 KiB whatever the filesystem, so a copy's bytes are the same wherever it is written. Its cost
is at most 4,095 bytes per run and always fewer than the run's whole blocks; the summary's `byte_copy` reports it.

**Concatenation.** Several inputs (a glob or a file list) with no filter, `--select` or computed column are one byte
copy: each input's row groups are copied whole, in input order, under one footer. The inputs' schemas must agree
column for column (names, physical and logical types, repetition, nesting and DECIMAL scale and precision); the first
that differs is refused, naming the file and the column where it parts from the first input's. Inputs that declare
different column orders are re-encoded instead. File key-value metadata (an embedded Arrow schema among it) is
carried by no write but UPDATE, so it never decides a concatenation.

**UPDATE.** `zpq query --query "UPDATE 'f.parquet' SET col = literal [, col = NULL ...] WHERE predicate"` sets the
matching rows' values by rewriting only the data pages that hold them; every other byte of the file is copied as it
lies, and shared on a filesystem that shares blocks. A rewritten page keeps its own encoding and codec (PLAIN,
DELTA_*, BYTE_STREAM_SPLIT, RLE booleans, or dictionary indices, the value appended to the chunk's dictionary when it
holds none), its version (V1 or V2) and its CRC, recomputed. A page whose size changes carries a pad in its header,
PageHeader field 20 (binary, short form, before the STOP byte), sized so the pages after it keep their offsets modulo
4 KiB; standard Parquet readers skip unknown Thrift fields. The statistics move with the edit: page header statistics,
the ColumnIndex entry (a boundary order the edit breaks becomes UNORDERED), the OffsetIndex sizes, the chunk's null
count and bounds (widened, never narrowed; a bound whose value was edited away is no longer marked exact), size
statistics and level histograms. The new value goes into the chunk's Bloom filter, whose old values stay (a false
positive is allowed), and a row group's `sorting_columns` is dropped when an edited column is one of its keys. A rewritten
page keeps its own length whenever it fits there, so nothing after it moves: the page indexes, Bloom filters and
everything else up to the footer stay where they lie, shared, overwritten only in the bytes an edit changed. A chunk
one of whose pages outgrows its length is copied whole after them, at its offset modulo 4 KiB, so its other pages stay
shared and no other chunk moves. (When an index entry cannot keep its length, every byte after the edit moves instead
and the page indexes and filters are written after the row groups.) The footer keeps every field the source wrote
(key-value metadata among them), and the bytes it shares with the source's are copied from it. In place, the result is staged beside the file, synced and renamed over it,
keeping its mode, and refused if the file changed while it ran; `-o` writes it elsewhere and leaves the file as it was.

- The literal is cast as a WHERE comparison casts it, and must be a value the column's type holds exactly; a FLOAT or DOUBLE column takes the nearest value (`SET x = 0.1`).
- `WHERE` is required; to rewrite a whole column, write a `SELECT` with `-o`.
- Any number of rows may match; the cost grows with the pages they touch. A statement that changes no value writes
  nothing.
- Refused, exit 2, naming the reason: repeated (LIST/MAP) columns, INT96 and FLOAT16 columns, encrypted files, S3
  targets, a page zpq cannot rewrite exactly, STRUCT fields (a leaf under a group), a value outside an 8- or 16-bit
  integer type's range, a glob, a second UPDATE of the same file while one runs, and the options that shape a result: `--format`, `--limit`,
  `--explain`, `--codec`, `--bloom-filter` and the profile options (`--select`, `--filter` and `--aggregate` cannot
  join `--query` at all). The options an UPDATE uses are `-o`, `--fsync`/`--no-fsync`, `--max-memory` and
  `--summary=json`; others, such as `-j`, are accepted. A file replaced, removed or rewritten while an UPDATE runs is refused (`InputChanged`), and
  `--max-memory` bounds what it holds as it bounds a SELECT.
- On ext4 and other filesystems that share no blocks, the copy is written in full: time and transient disk grow with
  the file. On btrfs or XFS with reflink they grow with the pages touched.

`--codec` sets the output codec. Without it, re-encoded output is SNAPPY and a plain copy keeps each column chunk's own
codec; with it, a plain copy recompresses any chunk stored in another codec. The `codec` field of the write summary names
the codec every written chunk uses, or is `"MIXED"` when a plain copy without `--codec` keeps chunks in more than one
(for example, inputs written with different codecs).

`--compress-priority` (the Lambda's `"compress_priority"`) sets how hard zstd works. `size`, the default, compresses
every page at level 3. `speed` is an opt-in that trades size for CPU: each page may instead be stored as raw blocks
(for pages nothing compresses, such as bit-packed dictionary indices), as entropy-coded literals with no match search,
or at level 1, each a standard zstd frame every reader decodes. The form is the one that costs least when an output
byte is worth 100 cycles, its size estimated by compressing four slices spread over the page, and it is kept only if
the whole page passes three checks: the frame is within 10% plus 1 KiB of the size the sample predicted, a raw or
literals-only page has no more than that to gain from a fast full-page match search, and a raw page no more than that
from entropy coding. A page that fails is compressed at level 3 too, and the smaller frame kept. Every step depends on
the page's bytes alone, so the output is the same at every `-j` and on every run. Pages under 16 KiB are compressed at
level 3.

`speed` has no bound relative to level 3. The checks search less than level 3 does (a 512 KiB window and matches of 6
bytes or more, where level 3 looks back 1 to 2 MiB for matches of 5), so a page that compresses only through matches
they miss is stored as raw blocks: its own size plus about 0.01%. An 8 MiB page repeating 600,000 random bytes, for
example, is written in 8,388,809 bytes under `speed` and 610,006 at level 3, 13.75 times smaller.
`--profile-summary` reports the priority and, under `speed`, how many pages took each form and how many failed their
checks.

**Order** is the input's: every output that lists rows (print, `--format`, `-o` writes and byte copies, several files,
S3 and Lambda) keeps files in the order given, then row groups, then rows, at any `-j`. `GROUP BY` lists groups in the
order they first appear in the input. Every scalar, grouped, and window `DOUBLE`/`FLOAT` `SUM` and `AVG` route uses
Neumaier compensated binary64 summation and preserves `-0.0` when summing only `-0.0` values; grouped `DOUBLE` `SUM` and
`AVG` are the same at every `-j`. Their last digits can differ with the memory setting or the execution route, which add
in different orders; where large values nearly cancel, more than the last digits can differ. A `DOUBLE` sum whose
running total passes the `DOUBLE` range is `Infinity`, as in DuckDB, even where later values would bring it back. For
float results each
fixed block of row groups folds into its own table and the blocks merge in input order, which can take up to about twice
the GROUP BY memory of `--unordered` (`--max-memory` counts it). `--unordered` (the Lambda's `"ordered": false`) gives
both up for speed: groups in no set order, float aggregates free to differ in their last bits.

**Read local files** through the page cache or explicitly: on Linux, an aggregate over files mostly not in the page
cache reads just the column chunks it needs, row group by row group, with io_uring (`O_DIRECT`) or `pread`, in a
bounded window; see [Local reads](local_io.md).

**Stream** S3-to-S3 with in-flight memory bounded independently of file size: multipart upload as the encoder
produces bytes, a sliding row-group window for re-encode backpressure, and parallel fetch across files.

```bash
zpq query data.parquet -o out.parquet \
  --filter "int8 BETWEEN -10 AND 10" \
  --select "name, qty * price AS revenue, coalesce(notes, '') AS notes"
```
