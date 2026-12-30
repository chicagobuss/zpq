# What zpq can do

What each part of zpq reads, filters, computes, aggregates and writes.

**Read** standard Parquet — V1 + V2 data pages; PLAIN / RLE / RLE_DICTIONARY / DELTA_BINARY_PACKED /
DELTA_LENGTH_BYTE_ARRAY / DELTA_BYTE_ARRAY / BYTE_STREAM_SPLIT / ALP encodings; SNAPPY / ZSTD / GZIP / LZ4_RAW /
UNCOMPRESSED codecs, plus the deprecated LZ4 codec in each container writers used for it (parquet-mr's Hadoop framing,
a bare LZ4 block, an LZ4 frame); all physical types including FIXED_LEN_BYTE_ARRAY; flat, struct, and LIST/MAP nested
schemas.
Row output supports numeric `LIST` columns of `FLOAT`, `DOUBLE`, and `FLOAT16` (including `FINITE_VECTOR`), and
filters allow `IS [NOT] NULL` and `COUNT` on them; whole-file copies keep them, and filtered or computed Parquet
and Arrow output write them as ordinary `LIST` columns (re-encoded `FINITE_VECTOR(n)` becomes `LIST` because PyArrow
refuses `FINITE_VECTOR` on group nodes and DuckDB reads it as a struct without `ConvertedType.LIST`). Other repeated
columns (other `LIST`s, `MAP`, legacy `REPEATED`) are refused by row output and filters; copies keep them. Bytes print
losslessly:
text when UTF-8, else `{"base64":...}`; UUIDs and INTERVALs in their own forms
([docs/binary-output.md](binary-output.md)).
Encrypted Parquet is refused: zpq does not decrypt.
ALP, for FLOAT and DOUBLE, is new in the Parquet format, which still calls it a preview. zpq reads it, and a copy that
keeps a file's pages keeps them in ALP. It never encodes values in ALP itself: columns it writes anew get another
encoding.

Read Parquet locally, on S3 or on Azure Blob Storage. [CSV input](csv.md) is local only, and zpq does not read standard
input. The same SELECT can read both formats; every SELECT needs a FROM. NDJSON (JSONL) is an output format.

**Filter** with `= != <> < <= > >=`, `IN` / `NOT IN`, `[NOT] BETWEEN x AND y`, `[NOT] LIKE`, `[NOT] ILIKE` (in SQL only),
`IS [NOT] NULL`, `AND` / `OR` / `NOT` and grouping parentheses (`--filter`: at most 33 deep), plus row-group stat pruning
before the reader fetches the data pages. Keywords and parentheses inside a quoted literal are the literal's; a quote inside one is
doubled (`'O''Reilly'`), and an unterminated quote is an error. NOT is three-valued: a row whose operand is NULL
passes neither `p` nor `NOT p`. `ILIKE` takes a literal ASCII pattern and folds ASCII letters (and the two characters whose lower case is
`k` and `i`: KELVIN SIGN and I WITH DOT ABOVE) as DuckDB's `lower` does; a pattern with another non-ASCII character is refused
(`IlikePatternNotAscii`). DATE / TIME / TIMESTAMP columns take quoted literals
(`'2024-01-01'`, `'2024-01-01 12:00:00.25'`, `'12:00:00'`) compared exactly: a literal finer than the column's unit is
not rounded to it. The exception is a DATE column, where a quoted literal's time of day is dropped, as in DuckDB; a
typed `TIMESTAMP '...'` is compared with its time. In SQL a literal may be typed and a constant folded:
`DATE '1998-09-02'`, `TIMESTAMP '1998-09-02
10:00:00'`, `CAST('1998-09-02' AS date)`, `'1998-09-02'::DATE`, `CAST('0.055' AS DECIMAL(15,2))` (0.06: ties round away
from zero, as in DuckDB; works in `WHERE` predicates — in `SELECT`, use numeric `CAST(0.055 AS DECIMAL(15,2))`, since
`CAST(VARCHAR AS DECIMAL)` is unsupported in expressions), `DATE '1998-12-01' - INTERVAL '90' DAY` (DuckDB adds an interval to a DATE as a TIMESTAMP,
the months first with the day clamped to the month's length), `.06 - 0.01`, `24 + 1`. Leading-dot (`.5`, `1.`),
exponent (`1e2`, `1e-2`), and digit-separator (`1_000`, `1_000.5`) numeric literals are accepted in SELECT, WHERE
(including integer comparisons, `IN`, and `BETWEEN`), window `ORDER BY`, and `--select`/`--aggregate` fragments. A number with an exponent, or
with a point and more than 38 digits, is a DOUBLE, as in DuckDB; any other is an integer or a DECIMAL. A FLOAT column
compares with a DOUBLE as it is (`f = 1e-1` finds no FLOAT 0.1) and with any other number in FLOAT (`f = 0.1` finds it);
one DOUBLE in an `IN` list or a `BETWEEN` makes the whole of it DOUBLE. A FLOAT16 column compares as a FLOAT only when
the column itself (or `min`/`max` of it) stands beside a constant (`=`, `IN`, `BETWEEN`), unless a set operation
combines it with integers or DOUBLEs; as a join key, beside a subquery, or in any expression (`abs(h)`,
`min(h) + 16777216`, `h = col`) it is a DOUBLE, where DuckDB reads a FLOAT, so a value that equals it only after
rounding to FLOAT (such as `1.5` beside `1.50000001`) does not match.
`--filter` rounds every number to FLOAT beside a FLOAT, and none beside a FLOAT16.
A typed literal compares with a column of its own kind: DATE and TIMESTAMP with DATE and TIMESTAMP columns (a TIMESTAMP against a DATE keeps its time of
day, as DuckDB compares them as TIMESTAMPs), DECIMAL with a numeric column. Against any other column it is refused
(`TypedLiteralColumn`), as is an INTERVAL anywhere but added to or subtracted from a DATE or TIMESTAMP literal or column (except UTC-adjusted `TIMESTAMP_NS`), a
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
greatest, floor, ceil or CASE of FLOATs alone, compares as FLOAT; FLOAT arithmetic (`f + i`, `round(f)`), or an
aggregate or window value over it, is refused in comparisons, join keys, and subqueries (`FloatArithmeticComparison`,
exit 2), since SQL rounds each of its steps to FLOAT and zpq computes in DOUBLE (cast the FLOAT column to DOUBLE first). A row where either side is NULL passes neither
the comparison nor its NOT. A side is evaluated only over the rows earlier conjuncts kept, so `z > 0 AND b / z > 3`
divides no zero. Row-group and page statistics prune `AND` conjuncts and `OR` disjunctions (`a < 10 OR a > 999`, `a NOT BETWEEN 10 AND 999`, `(a = 1 AND b = 11) OR (a = 1002 AND b = 52)`, `a < 2 OR a IS NULL`) whenever every branch constrains readable columns and no earlier expression step can fail on a row (`--scan-all` disables pruning and gives identical results and errors). Statistics still do not prune general two-expression comparisons such as `a - b < 10`. IN and BETWEEN also take a computed left side, as in
`substring(phone, 1, 2) IN ('13', '31')`, and in SQL, `IN` list members, `BETWEEN` bounds, searched `CASE` conditions and aggregate `FILTER` clauses can compare columns and expressions. `LIKE` / `ILIKE` patterns, simple `CASE c WHEN v` values and `--filter` flags still require literals.

**Joins** (`zpq query --query`): `INNER`, `LEFT [OUTER]`, `RIGHT [OUTER]` and `CROSS JOIN`, comma joins, `JOIN` and `LEFT JOIN ... USING`
with one column or several, and nested joins such as `a LEFT JOIN (b JOIN c ON ...) ON ...`, over any number of tables. Any input can
stand on either side: a local Parquet or CSV file, a glob, a Parquet file on S3 or Azure, a CTE, a derived table, or the same file again. A key may be there more
than once on both sides, joins may close a cycle, and `ON` takes any condition: several equalities, a key that is worked out
(`a.k = b.k + 1`), a comparison (`a.v < b.v`), or none (`ON TRUE`).

An equality between the two sides is looked up in a hash table. Its two sides may be integers, DECIMALs, FLOAT or DOUBLE in any
combination but FLOAT with DECIMAL (write `CAST(f AS DOUBLE)`), two texts or BLOBs (compared by their bytes), or two
values of one other type: BOOLEAN, DATE, TIME, TIMESTAMP or UUID. A key computed by FLOAT arithmetic (or an aggregate or
window value over it, such as `a.x + 1 = b.x`) is refused (`FloatArithmeticComparison`, exit 2): write
`CAST(a.x AS DOUBLE) + 1` to join in DOUBLE.
Other pairs are refused as `JoinKeyTypeMismatch` (exit 2), such as a number with a text or a DATE with a TIMESTAMP: cast one side.
Some pairs can be compared but not looked up: TIMESTAMP with TIMESTAMP WITH TIME ZONE or INT96, TIMEs in two units, BOOLEAN with a
number, FLOAT with DECIMAL, and UUID with a BLOB of its 16 bytes. Beside another equality, zpq compares them for each pair of rows that agrees in that one. Alone they
are refused too, and the message says what to write instead.
`INTERVAL` is no key (`JoinKeyType`, exit 2), and a LIST, MAP or STRUCT cannot be a join key.
A whole struct can go through a join to Parquet output. For a nested field such as `a.st.x`, select
`st.x AS x` inside a derived table first and join on `a.x`.

Without `ORDER BY`, the rows come in the order of the largest eligible table ([Join order](output-format.md#join-order)), the same with any
number of workers and any memory limit (chains of more than 64 tables run in written order instead of largest-eligible-table order). Tables other than the one being scanned are held in memory, with only the rows that pass their own conditions and the
columns that the query needs. A `LEFT JOIN` holds its right side, and a `RIGHT JOIN` its left.
For totals or groups ordered by all their keys, zpq may hold the larger table when the footer proves
a filter will shrink it enough. Check `--explain` for the choice. If they don't fit into
`--max-memory`, the query ends with exit 1 and says how much it had and asked for; nothing is written to a scratch file.
`SELECT *`, `t.*` and `USING` name their columns as DuckDB does (a repeated name becomes `id_1`).

Subqueries in `WHERE` become joins too, by themselves or joined to other conditions by `AND`:

| | |
|---|---|
| `x [NOT] IN (SELECT ...)` | Any query with one column, also with `GROUP BY`, `UNION`, joins, or `ORDER BY` and `LIMIT`. NULLs count as in SQL. Also in the `ON` of a join. In a `LEFT` or `RIGHT JOIN`, `x` has to be of the table that may have no match |
| `x IN (SELECT ... WHERE b.k = a.k)` | Correlated, by equalities and other conditions |
| `[NOT] EXISTS (SELECT ...)` | Correlated to one or several outer tables, by equalities and other conditions, or not at all |
| `x > (SELECT avg(v) ...)` | One value, also correlated |

A condition in `ON` that fails on a row, such as `CAST(a.s AS INT) = b.n` where `a.s` is `'x'`, ends the query only if that row is compared
with one of the other table. If the join has other equalities, only pairs that agree in those are compared. With several joins, the
sizes of the tables decide which pairs that is, never the number of workers, the memory limit or the output.

Not supported, and refused by name before execution: `FULL JOIN`, `NATURAL JOIN`, `RIGHT JOIN ... USING` (all `UnsupportedJoin`,
exit 2), `LATERAL` (`LateralNotSupported`, exit 2), a correlated `NOT IN`, `IN` outside of `WHERE` and `ON`, `EXISTS` outside of `WHERE`, both under `OR`, `EXISTS`
with `LIMIT`, and a correlated value in the SELECT list (`SubqueryNotSupported` or `UnsupportedQuery`, exit 2). `SEMI JOIN`, `ANTI JOIN`,
`ASOF JOIN`, `= ANY` and `< ALL` are syntax errors here.

**Set operations** (`zpq query --query`): `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` of two or more SELECTs, each an ordinary
query of its own (a scan, an aggregate, a GROUP BY, a DISTINCT, `SELECT *`), grouped as DuckDB groups them (`INTERSECT` first, then
`UNION` and `EXCEPT` left to right, parentheses honoured), with trailing `ORDER BY`, `LIMIT`, and `OFFSET` applying to the whole result
and a parenthesized SELECT keeping its own. The result is named by the first SELECT. NULLs are equal in `UNION`, `INTERSECT` and
`EXCEPT`, as are all NaNs and the two zeros (which one is printed is arbitrary, as in DuckDB). An INT96 column beside a
TIMESTAMP in nanoseconds is refused; `epoch_ns(t)` in every SELECT combines them exactly, as BIGINT.
Set operations run directly inside the
query engine without staging branches to a scratch Parquet directory (`UNION ALL` streams arms in order; `UNION`, `INTERSECT`, and
`EXCEPT` deduplicate within `--max-memory`). The output may not be a file any branch reads (`InputOutputSame`, exit 2; hard links and symlinks included).
Branch column counts and types are checked from branch schemas at bind time (before any branch runs, including for empty branches): the
two sides' column types must be equal, or a bare SQL `NULL` literal branch (which adopts the sibling branch's type; folded all-NULL
calls such as `COALESCE(NULL, NULL)` keep their bound type), or signed integers of any width (`BIGINT`), or a signed integer with a `DOUBLE`
(`DOUBLE`), and a column of any type that is non-null on one side and nullable on the other is widened to nullable. Any other type
difference is `SetOperationTypes` (a `FLOAT` with a `DOUBLE`, `DECIMAL`s of different scales, a `DATE` with a `TIMESTAMP`, text with a
number, unsigned integers of different widths; exit 2), and a different column count is `SetOperationColumns` (exit 2). Such a column
compares by its type, not by how the file spells it: the old ConvertedType annotation and the LogicalType one count as the same type,
while a UTC-adjusted `TIMESTAMP` and a local one stay different types, and the output keeps the first branch's annotation as its file
wrote it. `INTERSECT ALL`, `EXCEPT ALL` and `UNION [ALL] BY NAME` are refused (`SetOperationAll`, `SetOperationByName`, exit 2), as
are an `ORDER BY` or `LIMIT` before an operator without parentheses (`SetOperationOrder`, exit 2) and a parenthesized combination with
its own `ORDER BY` or `LIMIT` (`SetOperationNesting`, exit 2). libzpq, the service, and the Lambda run them as the CLI does. Integers
of different widths come out as `INT64`.

**Grouping sets** (`zpq query --query`): `GROUP BY ROLLUP (...)`, `CUBE (...)` and `GROUPING SETS (...)`, alone or beside plain
keys and each other (the elements of a GROUP BY multiply, as DuckDB's do; a repeated set repeats its rows), with
`GROUPING(k, ...)` and `GROUPING_ID(k, ...)` (a BIGINT, the first key the highest bit), WHERE and HAVING per set, window functions
and QUALIFY over the groups of all sets, and one ORDER BY / LIMIT / OFFSET for the whole result. The empty set is a scalar
aggregate, so ROLLUP over no rows gives its grand-total row, as DuckDB. A set whose keys are all in another set is computed from
that one's groups, so ROLLUP and CUBE read their input once; sets of which neither contains the other each read it. There are at
most 64 sets of 64 keys (`GroupingSetsTooMany`). A key is a column or an expression, quoted names included
(`ROLLUP ("group")`), and its output is NULL in a set that leaves it out, as is what a select item computes from it
(`coalesce(a, 'all')` reads `all` there). Such a query can be a branch of a set operation, a CTE or a subquery, and can have
`SELECT DISTINCT`. ROLLUP and CUBE can stand inside GROUPING SETS. Refused: one of them inside another ROLLUP or CUBE
(`GroupingSetsNesting`) or inside a set in parentheses, and `GROUPING` of anything but a key as the GROUP BY writes it
(`GroupingSetsGrouping`); in a query without grouping sets there is no `GROUPING`. Lists follow DuckDB's grammar: one trailing
comma is ignored (`GROUPING SETS ((a),)`), any other empty entry and an empty `ROLLUP ()`, `CUBE ()` or `GROUPING SETS ()` are
syntax errors, and `()` among the sets is the grand total. A HAVING that names a key a set leaves out reads it as NULL there
(`HAVING a IS NOT NULL` drops the grand-total row); `count(a)` and the like keep reading the column.

**CTEs and subqueries in FROM** (`zpq query --query`): `WITH a AS (...), b(x, y) AS (...)` (a later CTE may read an earlier
one, `[NOT] MATERIALIZED` is accepted and changes nothing), `WITH` inside any subquery (an inner name shadows an outer one), and a
SELECT in parentheses in FROM or JOIN, with or without an alias and a column list (`(SELECT ...) AS t(x, y)`). Nested derived tables
go about 164 deep (past what the parser holds: `QueryTooDeep`). Names compare without case, quoted or not; a quoted string in FROM
is always a file. A column list names the first columns, and names past the columns are ignored. DuckDB refuses
them for a subquery in FROM, but not for a CTE. All of it is one plan:
a body runs with the query around it, a filter reaches the files through one that is read once, only columns that something reads are
decoded, and nothing is written to disk. A CTE that nothing reads is not computed. One that is read several times is computed once,
and its rows are held under `--max-memory`. If they don't fit and it only picks rows and columns from one source that is sure to stay
the same, the query starts again and reads the files anew for each use; otherwise it is refused for lack of memory. A body computes
every column it selects, so a CAST that fails in a column the outer query never reads is still an error (DuckDB skips it). Refused
by name: `WITH RECURSIVE` (`CteRecursive`), two CTEs of one name (`CteDuplicate`), a CTE that reads itself (`CteCircular`) and
`LATERAL` (`LateralNotSupported`). A subquery in FROM that names a column of a table beside it, which DuckDB runs as LATERAL, doesn't
know that column (`UnknownColumn`), and a WITH list or alias that does not parse is a syntax error (`SqlParseError`). libzpq and
the service run them as the CLI does. For how a refusal exits see [exit status](cli-output-contract.md).

**Names for a subquery's columns.** `FROM (SELECT * FROM 'f.parquet') q(a, b)` names them in order. A struct counts as
one column there, and its fields go by the new name: with `q(k, l)`, `l.a`.

**A subquery as a value** (`WHERE x > (SELECT avg(y) FROM 'f')`): in `WHERE`, `HAVING`, `SELECT`, a join's conditions and any
expression in them. It must give one column (multi-column subqueries are refused as `SubqueryNotSupported`, and a whole
struct as `NestedColumnSelected`). An empty result gives NULL, and more than one row is `SubqueryRows`. Each uncorrelated
scalar subquery runs once inside the query engine as a typed value, before the query, under the same memory limit, and
compares as a column of its type does (including `FLOAT`, `TIME`, `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP_NS`, `UINT64`
in expressions, `NaN`, infinities, and text containing NUL bytes; a FLOAT column against a DOUBLE value compares as
DOUBLE, and an integer does not compare with a DATE). It sees the query's `WITH` tables. A correlated scalar subquery in
`WHERE` (equality ties `inner.k = outer.k` to non-null-supplied outer tables, no inner `GROUP BY`/`HAVING`/`ORDER BY`/`DISTINCT`/`LIMIT`/window) is
lowered via a `LEFT JOIN` to a grouped table on its correlation keys, supporting `OR`, `NOT`, `IS NULL`, `COALESCE`,
`CASE`, `count(*)` and empty groups (unmatched outer rows receive `NULL` or `0` for `count(*)`).
Refused by name (`SubqueryNotSupported`): correlated scalar subqueries in `SELECT` or `HAVING`, with inner
`GROUP BY`/`HAVING`/`ORDER BY`/`DISTINCT`/`LIMIT`/window, or with non-equality correlation. A `SELECT`
item that holds a subquery needs an alias. `--explain` is available.

**Expression depth.** A query's expressions may nest as deep as DuckDB 2.0's `max_expression_depth` allows, 1000 by default. The
depth counts the expression nodes on the longest path under a clause's expression (an operator, a call, a cast, a CASE, a leaf), and a
run of one `AND` or of one `OR` counts once, as DuckDB's flattened conjunctions do. At the parser ceiling, 994 operators in a
`SELECT`, `GROUP BY` or `ORDER BY` chain—and 993 in a `WHERE`, `QUALIFY` or `HAVING` comparison, or 992 in a join's
`ON a.id = b.id AND b.id < chain`—are refused as `QueryTooDeep` (exit 2), matching DuckDB. A constant chain on the value side
of a `WHERE` or join `ON` comparison (`WHERE id < 1 + 1 + ...`) is folded to a literal, so at the default limit 992 operators
answer in `WHERE` (991 in `ON`). A subquery held by an expression (`IN (SELECT ...)`,
`EXISTS`, a scalar subquery) costs six levels, as it does DuckDB; a derived table, a CTE and the branch of a set operation start
afresh. A chain of derived tables can reach the parser limit at about 164 nested SELECTs. The refusal gives the query's own depth. `--max-expression-depth N` raises the limit to N, any whole number from 1; libzpq takes
it as the `max_expression_depth` option of `zpq_open`, and the service and the Lambda as the operator's `ZPQ_MAX_EXPRESSION_DEPTH`,
never as a request field (a request that named it could raise its own admission limit); the WASM build keeps the default. It lengthens
only a constant chain that a column or an aggregate is compared with, in `WHERE`, `ON`, `HAVING`, `QUALIFY`,
`CASE WHEN` or `FILTER` (zpq folds it to a literal).
Parentheses, calls, CASE, subqueries, CTEs, derived tables and parenthesized set operations are held to what the parser reads (1000 levels, `QueryTooDeep`, exit 2) and to the thread's stack
whatever N is, so raising it cannot overflow a stack, where DuckDB's setting can; the refusal of a nesting says so and names no flag.
A long chain is bounded by memory: its text and its tree are drawn from the query's `--max-memory` as it is parsed, and past that it is
refused with the memory diagnostic before the tree is built. Every entry names that budget: the CLI's `--max-memory` (the available memory when it names none), the request's
`max_memory` in libzpq and the service, and the request's `max_memory` in the browser build; the unit tests' own two-argument entries alone
name none, and a parse there is unbounded. A CTE's or a derived table's outer query and a set operation's trailing clauses are the user's own
text, and are held to both the limit and the budget before the first stage runs.
`--max-expression-depth` does not raise the other limits. In every other computed expression at most 32 operators or
calls can be inside each other; 33 are refused (`ExpressionTooDeep`, exit 2). That goes for `SELECT`, `GROUP BY`, `ORDER
BY`, `QUALIFY`, `HAVING` and arithmetic on aggregates, also for a chain of constants (`SELECT 1 + 1 + ...`) or of `//`,
and for a `WHERE` or `CASE` expression that reads a column. Groups of `AND` and `OR` inside each other can go 60 levels
deep in SQL if they hold plain comparisons, fewer if those calculate something, and 33 in `--filter`
(`FilterTooDeep`, exit 2; the message names the 33 of `--filter` in every case). A query can have 64
grouping sets (`GroupingSetsTooMany`, exit 2). Past 1000, results are checked against DuckDB with its limit and stack
raised, against PostgreSQL 16 and against exact arithmetic.

**More scalar functions.** A column of the query's one table may be written `t.g` (its alias, else the file's own name).
`epoch(t)` (also `date_part('epoch', t)` and `EXTRACT(epoch FROM t)`) is a DATE's or TIMESTAMP's seconds since the epoch as a
DOUBLE, `epoch_ms`, `epoch_us` and `epoch_ns` of one count that unit as a BIGINT (milliseconds rounded half away from zero), all
NULL for an infinite time and an error where DuckDB's overflow; a TIMESTAMP WITH TIME ZONE is computed as DuckDB does, which is
not the same double as a TIMESTAMP's. `cbrt`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `degrees`, `radians` and `atan2` of
numbers are DOUBLEs through the C library, whose last digit can differ between macOS and Linux, and between the released
Linux programs and DuckDB. `sign(x)` is -1, 0 or 1, and `trunc(x)` rounds toward zero (a DECIMAL(p, s) to
DECIMAL(p, 0)). `ln`, `log2`, `log10`, `exp`, `sin`, `cos`, `tan`
and `pow` are not offered: DuckDB's binary carries an older math library whose results differ from a current one's in
the last digit for 1 to 50 percent of inputs (and in the sign of a NaN),
so they stay unknown functions. `starts_with` (`prefix`), `ends_with` (`suffix`), `contains` and `regexp_matches(s, 'pattern'
[, 'options'])` of a text against a constant are BOOLEANs in a SELECT, an aggregate argument (`bool_or`, `count`), a GROUP BY
key, under `coalesce` and `CASE`, and in WHERE (alone, under NOT, AND, OR, and in an aggregate's FILTER). `dayname`,
`monthname` (English names), `last_day` (a DATE; an error past DuckDB's last DATE), `weekofyear`, `strpos` / `instr` (the 1-based
character position of a constant text, 0 for none; `position(needle IN s)` is its spelling), `concat_ws('sep', a, b, ...)` (NULLs
skipped; texts only, so write a bare NULL as `CAST(NULL AS VARCHAR)`; the separator can't be NULL),
`ascii(s)` (the first code point, an INTEGER; 0 for `''`), `chr(n)` (a code point of Unicode, not a surrogate; an
INTEGER or narrower, a BIGINT being no function DuckDB has either; an error otherwise), `repeat(s, n)` (`n` a constant; `''` for
`n` of 0 or less; an error past DuckDB's longest text, 4 GiB) and `mod(a, b)` (`a % b`) match DuckDB too. A function whose second
argument must be a constant (`contains`, `strpos`, `position`, `repeat`, `regexp_matches`) refuses a column. `reverse` stays unknown: DuckDB reverses grapheme clusters, and zpq has no Unicode segmentation table.

Of a `TIMESTAMP_NS`, `dayname`, `monthname`, `last_day`, `date_trunc`, and casts to `DATE` or `TIMESTAMP` first round to the
nearest microsecond (as DuckDB 2.0 does: `2023-12-31 23:59:59.999999999` gives `dayname` `Monday`, `monthname` `January`,
`last_day` `2024-01-31`, `date_trunc('day', t)` and `CAST(t AS TIMESTAMP)` `2024-01-01 00:00:00`, and `CAST(t AS DATE)`
`2024-01-01`). Numeric extraction parts (`year`, `month`, `day`, `hour`, `minute`, `second`, `dayofweek`, `isodow`,
`dayofyear`, `week`, `weekofyear`, `quarter`, and `date_part` / `EXTRACT`) drop what is below a microsecond (`year` 2023,
`month` 12, `day` 31, `hour` 23); DuckDB's own `month(t)` is 1 there while its `date_part('month', t)` is 12.
`strftime(TIMESTAMP_NS, ...)` is refused (`TypeMismatch`).

A computed column of a row query that has no `AS` is named as DuckDB names it: the expression printed back, every binary
operation in parentheses (`(n + 1)`, `((n * 2) + 1)`, `(-(n))`), function names in lower case and in double quotes when they
are keywords (`abs(n)`, `"year"(d)`, `"left"(s, 2)`), `coalesce` and `ifnull` as `COALESCE(...)`, a cast with its type
(`x::INT` becomes `CAST(x AS INTEGER)`, `CAST(x AS DECIMAL(8,2))` becomes `CAST(x AS DECIMAL(8, 2))`).
A DATE or TIMESTAMP literal also takes a CAST name. A plain `t.x` gives `x`. Aggregate and GROUP BY outputs keep their own long-standing names (`sum`,
`count`, a key's text as written). A row column that DuckDB prints another way, or that zpq rewrites before it reads (`CASE`,
`//`, `EXTRACT`, `POSITION`, `TRY_CAST`, a calculation such as `t.x + 1` or a cast to `VARCHAR(20)`) is
refused as `SelectAliasRequired` until it is given an alias (`substring(x FROM ...)` gets a default name). That is decided item by item: a rewrite in the WHERE (an ILIKE, a
`position(..)`, a `DATE '..'`) or another item's qualifier does not stop `n + 1` being named `(n + 1)`.

`COLUMNS('regex')`, `COLUMNS(*)` and `COLUMNS(* EXCLUDE (a, b))` in the SELECT list stand for the columns they name, as in DuckDB:
the select item that holds one is written once per column (the regular expression matches anywhere in the name, RE2 syntax, and
is read against the top-level columns of the table's first file), with the column's name as the item's name
(`max(COLUMNS('^l_.*date'))` is `max(l_shipdate) AS l_shipdate, ...`). One `COLUMNS` per item, in the SELECT list of a query over
local files, globs, joins, S3, Azure, CSV, CTEs or derived tables; a pattern that matches nothing is `ColumnsNoMatch`, an EXCLUDE of a column the table lacks
`ColumnsExcludeMissing` (a trailing comma and quoted names are allowed), and a list of names, a lambda, `REPLACE` or `RENAME`,
two in one item, or one in WHERE or HAVING is `ColumnsNotSupported`; an RE2 pattern zpq does not have
(`\pL`) is `UnsupportedRegex`. An alias on the item, quoted or not, is the name of every column it expands to, so on an item that expands to more than one column it makes output names that share one, which is refused (`DuplicateOutputColumn`: zpq's output columns have distinct names, in every query; DuckDB prints them all). A `COLUMNS(` in
a comment is no call. A set operation or a grouping-set query expands each of its
queries on its own.

Window functions in the SELECT list: `row_number()`, `rank()`, `dense_rank()`, `percent_rank()`, `cume_dist()`, `ntile(n)`, `lag` / `lead(x [, n [, default]])`,
`first_value` / `last_value(x)`, `nth_value(x, n)` (`n` and `ntile`'s count are constants of at least 1) and
`sum` / `count` / `avg` / `min` / `max(x) OVER ([PARTITION BY ..] [ORDER BY ..] [frame])` (and `count(*)`), alone or inside
arithmetic, a function call or a cast, over a row query, a join, or the output of a GROUP BY (`rank() OVER (ORDER BY sum(x) DESC)`),
with the query's own ORDER BY / LIMIT / OFFSET and a `UNION` of such queries. The frame is the default (the partition's start to the
row's last peer; the whole partition without an ORDER BY), `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW | UNBOUNDED FOLLOWING`,
or `ROWS BETWEEN` `UNBOUNDED PRECEDING | n PRECEDING | CURRENT ROW | n FOLLOWING` and `n PRECEDING | CURRENT ROW | n FOLLOWING |
UNBOUNDED FOLLOWING` (an empty frame has a NULL sum and a zero count). A `RANGE` frame may also have an offset — `n PRECEDING` / `n
FOLLOWING` written as a whole number or a decimal, or `INTERVAL ..` on a DATE or TIMESTAMP key — over exactly one ORDER BY key whose
type the offset reaches (an integer, DECIMAL, DOUBLE, DATE or TIMESTAMP; an INTERVAL needs a DATE or TIMESTAMP, and a number is
everything but a TIMESTAMP). The key and the offset add in the key's type, as DuckDB adds them: a TINYINT key with `1 FOLLOWING`
at 127 is `WindowRangeOverflow`, `200 PRECEDING` on it adds in INTEGER, a decimal offset is rounded half away from zero to the
scale the key's 38 digits leave, and a key that is NULL frames its own NULL peers (`WindowRangeKey` names an offset the key does not take, `WindowNotSupported` or `BadInterval` a bound in the incorrect
direction, `WindowRangeCast` a key or an offset needing more than 38 digits once both are at one scale). DuckDB's limits hold: a
DECIMAL key's bound is checked against 38 digits, an integer key with a fractional offset is cast to `DECIMAL(38, scale)`
first, a DATE's day delta stays within the days a DATE holds, and a DATE takes only an INTEGER offset (`3000000000 PRECEDING`
leaves the days a DATE holds and is `WindowRangeOverflow`; DuckDB binds no `-(DATE, BIGINT)`).
Results are DuckDB's: ranks and counts BIGINT, `percent_rank` / `cume_dist` DOUBLE, `lag` / `lead` /
`min` / `max` the argument's type, integer sums added exactly frame by frame and, like zpq's plain `sum`, BIGINT in a Parquet file, where
one past 64 bits is `AggIntTooWide`, and written out in full in JSON and CSV (DuckDB's is a HUGEINT, which its own Parquet writer
turns into a DOUBLE), DECIMAL sums DECIMAL(38, s)
(`WindowSumOverflow` past 38 digits; DuckDB errors on some frames that fit), averages
of integers DOUBLE, finalized as DuckDB does, sums and averages of DOUBLE or FLOAT nullable DOUBLE (exact until the last step and rounded once,
identical at every `-j`, with any memory limit and in any row order; frames of only `-0.0` return `-0.0`), and averages of a DECIMAL(p, s) a nullable DECIMAL(q, s + q - p), q = min(38, p + 4):
the frame's exact sum over its count rounded once, half away from zero, as a bare `avg()` answers it (DuckDB's is a DOUBLE; a
frame whose sum passes 128 bits still averages). A window call's argument that is a bare `avg()` of a DECIMAL reads that DECIMAL, as an outer query over a CTE
does. Covered by differential checks against DuckDB 2.0 on fuzzed data (ties, NULL keys and values,
DESC / NULLS FIRST, frames past the partition's ends, one-row partitions, and RANGE offsets over TINYINT, INTEGER, BIGINT, UBIGINT,
DECIMAL, DOUBLE, DATE and TIMESTAMP keys, at the edges of a DECIMAL(38, s), a fractional offset on an integer key and a DATE's
day range) and in `sql_windows.json`.
How it runs: the rows of the query without its window calls are held in memory, only the columns that something reads, and sorted once
for each distinct `PARTITION BY` and `ORDER BY`. Several workers share the sorting and the partitions, and the answer is the same at
every `-j`. All of it counts towards `--max-memory`, nothing is written to disk, and a query that needs more is refused with
"the query needs more memory than --max-memory allows". Without an outer ORDER BY the rows leave in the input query's order, and a
window with no ORDER BY sees them in it (DuckDB leaves the order unspecified: it returns the rows in the order of its last sort). Ties in
an ORDER BY are in input order; DuckDB's row_number and ROWS frames over ties are unspecified, so a query that depends on them should
break its ties.
`QUALIFY <condition>` keeps the rows whose condition holds after the windows are computed: comparisons (including
unquoted `TRUE`/`FALSE` literals), AND / OR / NOT, IS [NOT] NULL,
`[NOT] LIKE`, BETWEEN and IN (including negative bounds), over window calls, the columns the query reads and arithmetic, and the aliases of select items, window or not (a column of
the table of that name is read first, then the last item of that alias, as in DuckDB; the alias stands for the item's expression wherever it
is written, inside a call or a window's argument), with or without WHERE, GROUP BY and HAVING. It goes before ORDER BY / LIMIT (after
them is DuckDB's syntax error, and refused), and the select list or the condition must hold a window call. `SELECT *` and
`SELECT * EXCLUDE (..)` may stand beside window calls, as may `t.*`, also over a join. `ntile`'s frame is ignored by DuckDB and
refused here; `first_value` / `last_value` / `nth_value` follow the frame (the default frame's last row is the row's last peer).
Refused by name: the window functions zpq does not have (`WindowNotSupported`), a RANGE offset the key does not take
(`WindowRangeKey`), and an offset not written as a literal or written negatively (a column, `1e5`, `-1 PRECEDING`, each
`WindowNotSupported`); GROUPS frames; `EXCLUDE`; a frame DuckDB's parser refuses; DISTINCT or FILTER on a window call;
`IGNORE NULLS`; a named `WINDOW` clause; a window call in WHERE, GROUP BY or HAVING (use QUALIFY); and a subquery in
QUALIFY.

The default of `lag` and `lead` can be NULL for every column. A column of integers, FLOAT, DOUBLE, DECIMAL or text also
takes a plain literal that fits its type, such as `-1`, `0.5` or `'none'`. For a DECIMAL, write a decimal point: `0.0`
for a DECIMAL(10, 2) and `0.` for a DECIMAL(10, 0), not `0`. Everything else is refused with exit 2, even with
an offset of 0, which never uses the default: a literal that doesn't fit as `WindowDefaultType`, a number or text for
a TIMESTAMP column as `WindowTimestampDefault`, and `TRUE`, `DATE '2024-01-01'`, a CAST or a column as
`WindowNotSupported`.

**Project** by column name, nested-aware: `events` resolves to every `events.list.element.*` leaf.

**Compute** new columns in SQL `SELECT` and with `--select`: arithmetic on numerics with promotion (`i32 + f64 → f64`; FLOAT arithmetic in a SELECT, an aggregate argument or a GROUP BY
key is computed and answered in DOUBLE, where DuckDB's is FLOAT, rounded at each step), string concat (`||`),
`coalesce(a, b, ...)` over any expressions, `nullif(a, b)` (NULL where `a` equals `b`, over columns or expressions), `IF(cond, a, b)` (two-branch `CASE`), `CAST(x AS BOOLEAN)` (and `TRY_CAST` / `::`, for `BOOLEAN` or `NULL` values only; integers, floats, decimals and text are refused as `TypeMismatch`), 1-arg `make_date(days)` (accepts `i8`/`i16`/`i32`/`u8`/`u16` columns or `i32`-range literals, not `BIGINT` columns), `epoch_ms(integer)`, 0-arg `count()`, `ucase`/`lcase`/`datepart`, `regexp_replace(s, pattern, replacement [, options])` (constant pattern, replacement and options), `EXISTS` with `GROUP BY`/`HAVING`, and `abs(x)` of an integer, DOUBLE or DECIMAL expression (the magnitude in the argument's type:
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
retain the exact nanoseconds, including timestamps outside the INT64 nanosecond range. `floor`, `ceil`/`ceiling`, `sqrt`, `isnan` and
`round(x [, n])` of a number (a DECIMAL floors and ceils to DECIMAL(p, 0) and rounds half away from zero, in the
precision DuckDB gives it; an integer or a DOUBLE floors and ceils to a DOUBLE; `sqrt` is a DOUBLE and NaN below zero;
`isnan(x)` returns BOOLEAN — true for either sign of NaN on FLOAT, DOUBLE and FLOAT16, false for finite, infinite,
integer and DECIMAL values, NULL for NULL, refused on non-numeric types, usable anywhere an expression or condition
works, and `WHERE isnan(x)` skips row groups only where NaN absence is proven;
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
integer part and larger scale) raises on a zero divisor, while a pair whose result passes 38 digits widens to DOUBLE and gives `-nan` on zero. `%` and `//` over aggregates work in `SELECT`, `HAVING`, and `ORDER BY` through the same expression evaluator as plain row queries. A SQL WHERE predicate takes them and matches DuckDB; only the `--filter` flag refuses them. The string functions count and cut text in characters (UTF-8 code points, as DuckDB does: a combining mark is a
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
specifiers: `%Y %y %m %d %H %I %M %S %j` (`%-` unpadded forms on `%m %d %H %I %M %S %y %j` only; `%-Y` is refused), `%f %g %n %p %a %A %b %B %h %w %u %U %W %V %G
%Z %z %c %x %X %T %%`; years print four digits from 0000 to 9999 and as many as they have beyond; infinite times print
`infinity`; `%Z` is empty for a TIMESTAMP and `UTC` for one with a time zone, which is read in UTC; an empty or unknown
format, such as `%e`, and a TIMESTAMP_NS argument from an INT64 column are refused). For INT96, `%n` prints all nine fractional digits and
`extract(nanosecond FROM t)` counts nanoseconds within the minute for INT96 and unadjusted TIMESTAMP_NS. Other supported functions include
`regexp_extract(s, pattern [, group [, options]])` one group of the first match (`''` where there is none, group 0 the
whole match, groups 0 to 9, DuckDB's option letters; the form with a list of group names is refused), the pattern, group
and separator being constants. A noncapturing group can repeat even if its contents already repeat, as in `(?:a+)+`.
For patterns such as `(ERROR|WARN).*timeout`, `regexp_matches` reuses transitions across rows in a tile. If the
worker's cache fills, matching continues without it.

`regexp_extract` and `regexp_replace` can take a longer match than DuckDB if a group
repeated without an upper limit (`+`, `*`, `{n,}`) can match nothing and has another choice after that. For the text
`a`, `regexp_extract(s, '(|a)+')` gives `a`, but `''` in DuckDB; `(?:\s*|a)+` and `(a??)+` differ too. `(a*)+` and
`(a|b*)+` agree with DuckDB, and `regexp_matches` isn't affected. `trim`, `ltrim` and `rtrim` strip Unicode's space
separators (U+0020, U+00A0, U+1680, U+2000 to U+200A, U+202F, U+205F, U+3000), not tabs or line breaks, as DuckDB's do.
`date_trunc` takes the parts microsecond, millisecond, second, minute, hour, day, week, month, quarter and year;
`decade`, `century` and `millennium` are refused ("unsupported part") though `date_diff` takes them. Where zpq is exact and
DuckDB 2.0.1 is not: `year(t)` of a TIMESTAMP_NS within 500 ns below a year's start is the year before (DuckDB's
`year()` rounds up, its `date_part('year', t)` agrees with zpq), and `epoch_ms` of a TIMESTAMP_NS answers where DuckDB
raises an error.
A TIME in CASE, `coalesce`, `least` and `greatest` stays a TIME; milliseconds beside microseconds give microseconds,
and nanoseconds (DuckDB's TIME_NS) mix with neither, as in DuckDB. Comparisons, `IN` and `BETWEEN` between TIMEs of
different units widen to the finer unit (milliseconds to microseconds, or either to nanoseconds). In SQL, arithmetic,
`sum` and a cast to anything but VARCHAR are refused, as in DuckDB; so are the date parts, `epoch`, `avg` and `median` of
a TIME, which DuckDB answers. To calculate with a TIME `t`, take its seconds from the text:

```sql
SELECT avg(CAST(substr(s, 1, 2) AS INTEGER) * 3600 + CAST(substr(s, 4, 2) AS INTEGER) * 60
         + CAST(replace(substr(s, 7), '+00', '') AS DOUBLE)) AS seconds
FROM (SELECT CAST(t AS VARCHAR) AS s FROM 'data.parquet')
```

Arrow has no UTC-adjusted flag for TIME, so a UTC-adjusted TIME exports its ticks as Arrow `time32`/`time64`.
An unannotated `BYTE_ARRAY` (BLOB) stays unannotated through expressions (including CASE, `coalesce`, `least`, `greatest`,
text functions, `||` and `string_agg`, so unannotated text files keep answering without writing invalid UTF-8); `CAST(b AS VARCHAR)`
formats non-printable bytes and `"`, `'` and `\` as `\xHH`, and `decode(b)` checks UTF-8 and returns VARCHAR.
In a SELECT, a BLOB doesn't cast to a number or compare with one: write `CAST(decode(b) AS INTEGER)`.
A UUID (`FIXED_LEN_BYTE_ARRAY(16)` with the UUID annotation) stays a UUID through CASE, `coalesce`, `least`, `greatest`,
`min`, `max`, `GROUP BY`, `DISTINCT`, `ORDER BY`, joins and windows; `CAST(u AS VARCHAR)` formats lowercase canonical
`8-4-4-4-12` text, and text functions, `||`, `decode`, `string_agg`, `LIKE` and mixing UUID with another type are refused
by name. Unannotated `FIXED_LEN_BYTE_ARRAY(n)` keeps its fixed width when all branches share `n`, widens to unannotated
`BYTE_ARRAY` (BLOB) when mixed or passed through text functions, formats via `\xHH` in `CAST(... AS VARCHAR)` and takes `decode()`.
An `INTERVAL` column (`FIXED_LEN_BYTE_ARRAY(12)` with the INTERVAL annotation) can be selected (`SELECT *`, bare column, `LIMIT`, or carried through a join), counted (`count(iv)`, `count(*)`), and tested for NULL (`IS NULL`, `IS NOT NULL`). Comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, `LIKE`), `ORDER BY`, `GROUP BY`, `DISTINCT`, `count(DISTINCT iv)`, windows, aggregates other than `count`, and expressions (`CASE`, `coalesce`, `least`, `greatest`, `nullif`, `CAST`, functions, operators) over an `INTERVAL` column are refused as `TypeMismatch`; join keys are refused as `JoinKeyType` (exit 2); and distinct set operations (`UNION`, `INTERSECT`, `EXCEPT`) are refused as `UnsupportedQuery` ("GROUP BY INTERVAL").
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
With `--select` instead of SQL `--query`, computed items need `AS`, and these forms belong to `--query` alone:
`CAST` / `TRY_CAST` / `::`, `IF`, `nullif`, `ifnull`, `concat`, `mod`, the date-part shorthands (`year`, `quarter`,
`month`, `week`, `weekofyear`, `day`/`dayofmonth`, `hour`, `minute`, `second`, `dayofweek`, `isodow`, `dayofyear`;
use `date_part` in `--select`), `EXTRACT`, `POSITION`, `substring(x FROM ...)`, simple `CASE c WHEN v`, bare
`TRUE`/`FALSE`/`NULL` literals, and typed `DATE`/`TIMESTAMP`/`INTERVAL` literals.

**Vectors.** Nearest-neighbor search over numeric `LIST` columns (`FLOAT`, `DOUBLE`, and `FLOAT16`) uses
`cosine_distance` (aliases `list_cosine_distance`, `array_cosine_distance`), `cosine_similarity`
(`list_cosine_similarity`, `array_cosine_similarity`), `euclidean_distance` (`list_distance`,
`array_distance`), and `inner_product` (`list_inner_product`, `array_inner_product`, `list_dot_product`,
`array_dot_product`). The two forms needed most often are searching with a vector written out and searching by the ID
of a row:

```sql
SELECT id, cosine_distance(v, [0.1, 0.2, 0.3]) AS d
FROM 'embeddings.parquet' ORDER BY d LIMIT 10;

SELECT id, cosine_distance(v, (SELECT v FROM 'embeddings.parquet' WHERE id = 5)) AS d
FROM 'embeddings.parquet' WHERE id <> 5 ORDER BY d LIMIT 10;

SELECT id, cosine_similarity(v, [0.1, 0.2, 0.3]) AS s
FROM 'embeddings.parquet'
WHERE NOT isnan(cosine_similarity(v, [0.1, 0.2, 0.3]))
ORDER BY s DESC LIMIT 10;
```

Check vector dimensions before searching with `len(v)`, `length(v)`, or `array_length(v)` (usable in `SELECT`, `WHERE`,
and `GROUP BY`, returning `BIGINT`; NULL elements inside a list are counted, an empty list gives `0`, and a NULL list
gives `NULL`). Distance and similarity functions always return `DOUBLE`, accumulated across 16 `f64` lanes and folded
pairwise (8-4-2-1) so results are bit-identical across CPUs; identical finite nonzero vectors give exact `0` cosine
distance and exact `1` cosine similarity, and `cosine_distance(a, b) = 1 - cosine_similarity(a, b)`.
Because zpq computes in `DOUBLE` while DuckDB computes in `FLOAT` for `FLOAT` lists, a tight cutoff can let different
rows through than DuckDB does, especially near zero (for example, `FLOAT` `[1, 0]` against `[1, 0.0001]` gives about
`5e-9` in zpq and `0` in DuckDB). A NULL list returns `NULL`; a NULL element
inside a list raises `ListNullElement`; unequal lengths raise `ListLengthMismatch` naming both lengths; empty lists
give `NULL` for cosine distance and similarity and `0` for Euclidean and inner product; zero vectors give `NaN` for
cosine distance and similarity and `0` for inner product; `NaN` propagates as `NaN`. Because `ORDER BY ... DESC` puts
`NaN` first (as in DuckDB), `ORDER BY cosine_similarity(...) DESC` puts `NaN` and zero vectors first, while
`ORDER BY cosine_distance(...)` puts them last; add `WHERE NOT isnan(cosine_similarity(...))` to drop them. Constant vectors may be written `[0.1, 0.2, 0.3]` (requiring an `AS` alias if
selected bare) or quoted `'[0.1, 0.2, 0.3]'`, rounded once to the partner column's element type (`DOUBLE` when both
arguments are literals); an invalid or out-of-range finite literal (`1e50` beside `FLOAT`, `1e5` beside `FLOAT16`)
raises `InvalidVectorLiteral` (exit 2), while explicit `inf`, `-inf`, and `infinity` are accepted. Typed list casts
(`[0.1, 0.2]::FLOAT[2]`, `CAST([...] AS FLOAT[2])`) and `ARRAY[...]` syntax are refused — write `[0.1, 0.2]` directly.

**Aggregate** with `sum / count / min / max / avg / avg_state`, `sum`, `avg`, and `avg_state` over `BOOLEAN` (`sum(b)` counts
true values as `INT64` in Parquet and arbitrary-precision integer in JSON, `avg(b)` is their share as `DOUBLE`, and
`avg_state(b)` returns that integer sum as `DOUBLE` alongside the non-null count), `bool_or` and `bool_and` of a BOOLEAN
(`max` and `min` of it: true if any, false unless all, NULL over no values), `var_samp` / `variance`, `var_pop`,
`stddev_samp` / `stddev` and `stddev_pop` of a number (a DOUBLE whatever the argument; an integer or DECIMAL counts as its
nearest double) returning the exact value over the inputs, rounded once to the nearest-even `DOUBLE` (with exact
single-rounded square root for `stddev_*`), identical at every `-j` and independent of row-group order. DuckDB adds up as
it reads, so its last digits can differ — and more than the last ones where values are large and close together. The
sample forms are NULL below two values, the population forms 0 for one, and several values with a NaN or an infinity among
them give NaN. `DISTINCT`, and a date, BOOLEAN or text argument, are refused. `arg_max(arg, val)` and `arg_min(arg, val)` (also `max_by`,
`min_by`, `argmax`, `argmin`: the `arg` of the row with the greatest or least `val`, rows with a NULL in either ignored,
NULL over none; the first such row of the scan on a tie, the same at every `-j`, where DuckDB's own tie varies with its
threads; `arg` an integer, date or time, DOUBLE or FLOAT, or text, answered in its own type, `val` any of those or a
DECIMAL (compared exactly), a DOUBLE with NaN greatest; a DECIMAL `arg`, a BOOLEAN on either side, an unsigned 64-bit
`arg`, the `n` form and `DISTINCT` are refused), `string_agg(text [, sep])` (also `group_concat` and
`listagg`: the non-NULL values in file, row-group and row order, joined by a constant separator, `,` by default; NULL
over none; empty texts count. The order is the scan order, the same at every `-j`; DuckDB's own
varies with its threads. Accepts text, JSON and binary/BLOB columns (refusing `uuid`/`interval`/`int96` and other
types); a non-literal separator and `DISTINCT` are refused. The
texts are held in memory, with four bytes each, against `--max-memory`), `median(x)` and `quantile_cont(x, q)` of an integer or DOUBLE
(a DOUBLE; NULLs skipped, NULL over none; linear-time selection sharing work across multiple quantiles of one column, with
NaN sorted last, `-0` before `+0`, and deterministic NaN bit preservation across x86-64 and aarch64; the position
`(n - 1) * q` interpolated exactly as DuckDB's x86-64 build does, so the answer is its own bit for bit and the same at
every `-j`; the quantile is a constant from 0 to 1. A FLOAT (a column, or an expression that reads one), DECIMAL, date,
BOOLEAN or text argument, a negative or non-constant quantile, and `DISTINCT` are refused by name. The values are held in
memory, 8 bytes each, against `--max-memory`), `approx_count_distinct(col)` (DuckDB's HyperLogLog
register for register, so the estimate is DuckDB's own and the same at every `-j`, except for `INT96`, which hashes
exact 128-bit nanoseconds rather than DuckDB's microsecond TIMESTAMP, and `FLOAT16`, which hashes as DOUBLE rather
than DuckDB's FLOAT; a BIGINT, 0 over no values; a bare
column of an integer, DECIMAL, DOUBLE/FLOAT/FLOAT16, DATE, timestamp of any unit (including `INT96`; a millisecond one hashes as the microsecond TIMESTAMP DuckDB reads it as), BOOLEAN or text/BLOB type: an expression, a TIME,
UUID, INTERVAL or `null_only` column is refused; each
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
keeps 18, with an overflow error past 10^18, as DuckDB's does. `round(max(small), -1)` (and `round` of a whole-number
aggregate with a digit count) keeps the argument's integer type in Parquet, matching DuckDB, where 0.6.4 wrote `INT64`.
Post-aggregate expressions in `SELECT`, `HAVING`, and `ORDER BY` share the full scalar expression evaluator (`%`, `//`,
`||`, `CASE`, `coalesce`, casts, and scalar functions over aggregates and grouping keys). FLOAT arithmetic such as
`max(f) + 1` is computed in DOUBLE, as in a SELECT without groups. In a comparison (`HAVING max(f) + 1 > 0`, or in a
`CASE`) it is refused (`FloatArithmeticComparison`, exit 2). `CAST(max(f) AS DOUBLE) + 1` works there.
`min`/`max` over `UINT64` supports `+`, `-`, `*`, and `round` (with overflow checked in
`UINT64`), and an ungrouped column beside an aggregate remains `ColumnMustBeGrouped` (exit 2). HAVING filters the groups before ranking. `SELECT DISTINCT a, b`
is `GROUP BY a, b` (NULLs one group), `GROUP BY ALL` groups by the SELECT items that are no aggregate (a constant is no key
of its own: constants alone keep one row per input row, and a constant beside only aggregates is refused by name), and `ORDER BY`
takes `NULLS FIRST` or `NULLS LAST`, NULLs last by default in either direction as in DuckDB. `SELECT DISTINCT` can use `*`, aggregates
and GROUP BY. Its ORDER BY items must appear in the SELECT list. `DISTINCT ON` is refused. A plain
row query can order by a column it doesn't print or by an expression, with or without LIMIT.
Ties keep input order.
As in SQL, `sum / min / max / avg` over no non-null values are NULL (JSON `null`, a null cell in `-o` parquet;
avg_state's pair becomes `{"sum": null, "count": 0}`) while `count` is 0.
`avg(x)` is the mean, one value in every format: DOUBLE for integer and floating `x` (the sum, its integers summed
exactly, divided once by the count), DECIMAL for a DECIMAL `x` (below). `avg_state(x)` is the same average as mergeable state for fan-out. It is refused inside SELECT expressions and scalar
subqueries (use `avg` for the mean), while `HAVING` and `ORDER BY` read its mean. Outside the outermost SELECT (derived tables, CTEs,
and `UNION` / `UNION ALL` arms), it expands immediately into two ordinary columns, `<name>__sum` and `<name>__count`
(an exact `DECIMAL(38, s)` sum for DECIMAL inputs, `DOUBLE` otherwise; referencing the bare alias is `UnknownColumn`,
and collisions with `<name>__sum` or `<name>__count` are refused as `DuplicateOutputColumn`). In the outermost SELECT,
JSON and NDJSON keep `{"sum": .., "count": ..}` (so a sibling column named `<name>__count` is allowed), while CSV,
Parquet, and Arrow emit `<name>__sum` and `<name>__count` columns and refuse ASCII case-insensitive collisions as
`DuplicateOutputColumn` (exit 2) before any output byte is written. Merging per-file answers with
`sum(<name>__sum) / sum(<name>__count)` is exact for DECIMAL, and for integers as long as each per-file sum fits in a
DOUBLE exactly (up to 2^53); past 2^53, merge `sum(x)` and `count(x)` instead, which are exact. You cannot average
means. Within one query, a double avg is the avg_state sum over its count, bit for bit, and a DECIMAL avg is the
avg_state sum over its count rounded once to the DECIMAL type (below).
`-o out.parquet` writes the result as parquet: one row, or one row per group with the same columns and values as the
JSON (avg_state as `<name>__sum` / `<name>__count`), with one difference: the Parquet column of an integer `sum` is an
INT64, so a sum past the INT64 range (`sum` of BIGINT or UBIGINT values that add past 9223372036854775807) prints in
JSON and CSV and stays `i128` inside CTEs, but fails under `-o` and `--format arrow` with `AggIntTooWide` (exit 1); use
`SUM(CAST(x AS DECIMAL(38,0)))` for a wider typed result.
An unfiltered `count(*)` over Parquet can use row-group metadata. For `min / max / sum`, zpq reads the values unless you
opt into trusting file statistics — see [What zpq believes](statistics-trust.md). `--max-memory`
limits what a query holds at once, whatever it does and whatever `-j` is. It is a working budget, not a guarantee on the
process's resident memory. Footers, plans, decoded pages, tables, rows to sort, fetched bytes and encoded output all draw
from one budget before they are allocated:
- **Smaller pieces before a refusal.** A query first runs at full speed. If its memory runs out, it starts over with one
  worker and the smallest pieces, and leaves out the rows that it has already given. Only if that doesn't fit either is
  it refused, with the step that asked for more and how much it held by then.
- **The least that a query needs** is one page and one dictionary of every column it reads, and the groups, tables or
  rows it has to keep. A subselect with a `LIMIT` and a `WHERE` or an `OFFSET` keeps the rows it lets through. The need
  is nearly the same for any number of workers. We test limits from 40 MB on; below that, a query runs if it can. Very
  wide tables can need more than 40 MB. A GROUP BY with 100 groups and a sum for each of 1,024 columns needed a limit of
  54 MB with pages of 17 KB, and 208 MB with pages of 160 KB. For 2,048 columns with the small pages it was 106 MB.
- **Input larger than memory:** files are read a row group per worker and a few thousand rows at a time. From S3 and
  Azure, the [read-ahead window](execution_knobs.md) depends on available memory and the plan.
- **Parquet output:** a row group that zpq encodes takes at most a sixteenth of the limit. That is the one thing
  `--max-memory` changes in a file, and only if you give it: see "Output layout" below.

What the process holds beside the limit: the binary, thread stacks, mapped input, and what its allocator keeps back.
With 1 to 16 workers, two sorts at their limit took up to 3 MiB more than that. For a hard ceiling, run zpq under a
cgroup `memory.max` or `ulimit -v`.

`--max-memory` has to stay well below such a ceiling, because it doesn't cover everything the process and the kernel
hold for it: with `--max-memory 512M` in a container of 512 MiB, the kernel can kill the query. In a container it's best
to leave the option out. zpq then takes at most three quarters of the container's limit (cgroup v2).

The default limit (`src/core/system.zig`) is three quarters of the memory size on Lambda; on Linux, 80% of available
memory, but at least 40 MiB before applying the cap of three quarters of a cgroup v2 `memory.max`; on macOS, half of
physical memory; on Windows, 80% of the smaller of free physical memory and what the process can still commit, but at
least 40 MiB; and 512 MiB where none of these can be read. Give it as bytes, or as a number (fractions allowed)
followed by `K`, `M`, `G` or `T`, with or without a `B`, in any case, all powers of 1024: `--max-memory 2GB`,
`--max-memory 1.5g`, `--max-memory 1073741824`. A space, an exponent (`1e9`) or a `MiB` spelling is refused (exit 2).

Environment settings are documented in [settings from the environment](execution_knobs.md).

Add `--explain` to a SELECT or a flag query to print its plan as one JSON object instead of running it.
It reads Parquet footers without reading data pages. For CSV it inspects the file to determine types.
UPDATE refuses `--explain`.

| Field | What it says |
|---|---|
| `ok` | `true` |
| `explain` | `true` |
| `workers` | how many workers `-j` allows. A phase uses fewer if its input isn't worth them |
| `max_memory` | the limit the query would run with, in bytes |
| `plan` | the plan in lines for people: the operations, and then each attempt with its phases, their workers, what the reader checks of the filter, and the steps. The words can change with every release |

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

**Arrow IPC output** (`--format arrow`): streams query results as uncompressed Arrow IPC record batches (each ends with
65,536 rows, or with the row that brings its values to 1 MiB) to stdout or a local `-o` file over the same column types
as `libzpq`'s Arrow C stream (nullable integers, floats, `decimal128`, temporal types, UTF-8, binary, and numeric `LIST`
columns of `FLOAT`, `DOUBLE`, and `FLOAT16`); other repeated `LIST`/`MAP` leaves, `DECIMAL` precision above 38, and
unsupported types refuse before writing. See [output-format.md](output-format.md).

**Parquet version.** `--parquet-version v1|v2` chooses a value-encoding profile; v2 is the default.
v2 writes a version 2 footer, V1 data pages, PLAIN dictionary pages and RLE_DICTIONARY dictionary data pages;
it uses DELTA encodings where selected. v1 writes a version 1 footer and V1 data pages, with PLAIN or
PLAIN_DICTIONARY values and no DELTA or RLE_DICTIONARY. v1 is DuckDB-V1-like, not a strict Parquet 1.0 file:
codecs, logical annotations and optional metadata are independent. A plain copy keeps the pages and encodings of its
input, with two exceptions. zpq can't copy
[some files with an unusual DECIMAL or NULL column](cli-output-contract.md) and encodes their values again. `v1` encodes
the values again too, because the
pages of the input may have encodings that a reader of version 1 files doesn't know. Only a copy that has columns that
zpq can't write from values as they are (lists, maps, columns in groups, INT96, FLOAT16) stays a copy. JSON requests use `"parquet_version": "v1"` or `"v2"`.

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
on `-j`). Several workers read and encode at the same time, and rows that are read before their turn wait in memory. If
that gets too much, the write starts over with one worker, which holds one row group. What went into a pipe can't be taken
back, so a file for a pipe is made in `TMPDIR` (or `/tmp`) first, but never where files live in memory: then `/var/tmp` is
used if `TMPDIR` isn't set. Without enough room there, one worker writes straight into the pipe. Every way gives the same bytes.
Plain copies coalesce consecutive small source row groups without decoding values. A merged group takes source
groups while it stays within the row target and the byte target, counted as the source chunks' encoded
`total_uncompressed_size` (pages plus headers). This encoded accounting differs from the reencoder's PLAIN value
accounting above. A source group already at target, or one its neighbours can't join within it (DuckDB's
122,880-row groups), copies whole. Dictionary entries are interned
and only nonidentity dictionary index streams are remapped; existing PLAIN, DELTA, BYTE_STREAM_SPLIT and ALP pages stay
encoded. The explicit memory limit applies the same one-sixteenth byte cap as reencoding, using encoded bytes here.
Different codecs, unsupported chunk shapes, dictionary-page overflow or insufficient merge working memory can end
a run early; the whole-group copy remains available. Compatible carried Bloom filters are unioned; incomplete or
incompatible coverage is omitted. Copies create or rebuild filters only for explicit `--bloom-filter` requests,
while the encoded pages remain unchanged. Floating-point and INT96 chunk bounds are omitted conservatively when
merging; floating-point page indexes retain source bounds with unordered boundaries and unknown NaN counts.
Set `--row-group-size 1` for copy-only grouping.

Under a filter, a row group whose statistics prove that every row matches is copied if the output has all of the file's
columns, in their order. It keeps its place, its pages and their encodings, and the rows that come before it are written
first, as a row group of their own. Copied pages whose codec isn't the output's are compressed again, on every core,
without decoding a value; so are those of a copy that only changes the codec, which keeps the source's row groups. In a
copy without a filter, `--columns` can name a field of a group, also one with repeated fields
(`--columns phoneNumbers.phone.number`): its chunks are copied, and the groups around it are kept. If only a part of a MAP
or a VARIANT is left, it's written as a plain group, because without its other fields it's neither. The same goes for
a list in the old form, without a group around its elements, of which only one field is left: readers would take that
field for the element. Computed columns are evaluated only for the rows the filter keeps.

**Structs.** A field of a struct is a column named by its path: `SELECT st.a, st.deep.x FROM 'f.parquet' WHERE st.a > 2`.
Its last name is enough where only one column has it. Both forms take the table in front: `SELECT q.a, q.st.a FROM 'f.parquet' q`.
A name has at most two dots in SQL, so quote a longer path: `q."st.deep.x"`.
- **Whole structs are written to Parquet:** `SELECT *`, `SELECT id, st` or `SELECT st AS q` with a Parquet output keeps
  the group with all its fields, through `WHERE`, `ORDER BY`, `LIMIT`, `DISTINCT`, subqueries and joins. A struct that is
  NULL stays apart from one whose fields are all NULL.
- **As text,** `SELECT *` gives the fields as columns of their own (`"st.a"`).
- **Elsewhere a struct is no value:** `SELECT st` as text, `count(st)` and `WHERE st = 1` are refused
  (`NestedColumnSelected`). Name a field instead.

**Parquet files that disagree on a column's type.** Every file in a glob or file list must have the same columns in the
same order; a missing or reordered column is refused in any case. A query over several files refuses a column that has
types which don't go together, but only if it needs the column's values. `count(h)`, `h IS NULL` and `h IS NOT NULL` ask
only whether there is a value, so they work, also through a subquery or a join.
Integer columns get the widest of the files' types. Signed beside unsigned gives BIGINT, and a UINT64 value past its
maximum ends the query with `IntegerNotBigint` (exit 1). UINT64 beside other unsigned types gives UINT64. zpq has no
arithmetic over a UINT64 column, so write `CAST(x AS DECIMAL(20, 0)) + 1` there. FLOAT or an integer type beside DOUBLE
gives DOUBLE, and an integer that a DOUBLE can't hold exactly ends the query with `IntegerNotDouble` (exit 1). FLOAT
beside integers of up to 16 bits gives DOUBLE too; beside wider ones it is refused, unless another file has a DOUBLE.
DECIMALs, also beside integers, get a DECIMAL with room for all of them, if 38 digits are enough. Text beside bytes
gives bytes.

**Copies share blocks.** A copied run of input bytes (a whole row group, or one projected column chunk) is placed at
the same offset modulo 4 KiB as in its input, after up to 4,095 zero bytes no footer offset points at, whenever the
run holds at least one whole 4 KiB block; a run that holds none goes where it is. Small row groups that zpq merges into
a larger output row group have their pages assembled in memory and written out, so they are not shared as a whole. When
the output is a local file
zpq made on the inputs' filesystem and that filesystem shares blocks (btrfs, XFS with reflink, ZFS block cloning, an
NFS 4.2 or SMB server that clones), which zpq asks it by cloning one block into the still-empty output, each run goes
by `copy_file_range`: its whole blocks are shared with the input instead of written, in almost no time and no new
space, and a plain copy maps its inputs rather than reading them ahead. Anywhere else (ext4, another filesystem, a
pipe, stdout, S3) the runs are read and written as before, the same bytes. `ZPQ_SHARE_BLOCKS=0` turns the sharing off.
The layout is a fixed 4 KiB whatever the filesystem, so a copy's bytes are the same wherever it is written. Its cost
is at most 4,095 bytes per run and always fewer than the run's whole blocks; the summary's `byte_copy` reports it.

**Concatenation.** Several inputs (a glob or a file list) with no filter, `--select` or computed column are one byte
copy: each input's row groups are copied whole, in input order, under one footer. The inputs' schemas must agree
column for column (names, types and nesting). Columns of different types get one type for all where the rule for files
that disagree on a column's type has one, and a file with another type may be encoded again. The first input that
differs in another way is refused, naming the file and the column where it parts from the first input's. When copied
row groups declare different column orders, byte-copying continues and omits `column_orders` from the output footer.
Parquet output from one file without joins keeps the embedded Arrow schema or Spark row schema and version when all
columns pass through in order with the same names, types, field IDs and nesting. Filters and sorts can thus preserve
Arrow fixed-size lists and timestamps with a time zone. An Arrow schema with a dictionary anywhere in it is dropped,
even on a plain copy, since merging row groups can change dictionary order or overflow its codes. String categories
then read back as strings.

The only file metadata allowed inside an Arrow schema is a pandas note identical to the one in the footer. A stored
index follows its rows. Only an unnamed range starting at zero with step one is kept. Other ranges cause both notes
to be dropped, even on a plain copy. Store the index in a column to preserve labels through a filter or sort.
zpq checks the message framing, field tree and index description without validating every field inside the notes.
Other file keys are dropped. A concatenation takes none of these notes.
UPDATE keeps the original metadata as described below.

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
- If the path is a symlink, the updated file takes the link's place, and the file behind the link keeps its old values.
- Any number of rows may match; the cost grows with the pages they touch. A statement that changes no value writes
  nothing.
- Refused, exit 2, naming the reason: a name in `WHERE` that a `SELECT` from the file takes for another column, repeated
  (LIST/MAP) columns, INT96 and FLOAT16 columns, encrypted files (exit 1 if the footer itself isn't encrypted), remote
  targets (S3 or Azure), `-o -`, `SET required_col = NULL`, duplicate `SET` columns, a page zpq cannot rewrite exactly
  (in ALP, for example), STRUCT fields (a leaf under a group), a value outside an 8- or 16-bit
  integer type's range, a glob, a second UPDATE of the same file while one runs, and the options that shape a result: `--format`, `--limit`,
  `--explain`, `--codec`, `--bloom-filter` and the profile options (`--select`, `--filter` and `--aggregate` cannot
  join `--query` at all). The options an UPDATE uses are `-o`, `--fsync`/`--no-fsync`, `--max-memory` and
  `--summary=json`; others, such as `-j`, are accepted.
- A file replaced, removed or rewritten while an UPDATE runs exits 1 (`InputChanged`), and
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
Profiles don't show the priority or the form that a page took.

**Order** is the input's: every output that lists rows (print, `--format`, `-o` writes and byte copies, several files,
S3 and Lambda) keeps files in the order given, then row groups, then rows, at any `-j`. `GROUP BY` lists groups in the
order they first appear in the input. **Sums of DOUBLE and FLOAT are exact until the last step:** all values are added without rounding, and the sum is
rounded once. So they are the same at every `-j`, with every memory limit and in whatever order the rows are read. A
sum of only `-0.0` is `-0.0`. `--unordered` (the Lambda's `"ordered": false`) used to give that up for speed. It is still
accepted and changes nothing.

**Local files** are mapped, and Linux is told which parts are read next. `--cache` used to choose between that and
direct reads. It is still accepted and changes nothing, as is `--fast-levels`: columns without NULLs are always read
that way. See [Local reads](local_io.md).

**Inspect and repack.** `zpq inspect FILE...` reads footers and at most a few bounded page headers to show the real
data-page version (`Parquet footer v2 (V1 pages)` when a v2 footer holds V1 pages) and at most one actionable finding:
1. **Untrusted or contradictory statistics** (from the writer table in [docs/writer-statistics.md](writer-statistics.md),
   `original.created.by`, or self-contradictory chunk bounds/NULL counts) — zpq ignores them when reading, while other
   readers may answer incorrectly from them.
2. **Unsplit embeddings** — large (`> 32 MiB` uncompressed) compressed V1 `LIST` chunks of `FLOAT`, `DOUBLE` or
   `FLOAT16` with no usable `OffsetIndex` (for example, PyArrow up to 26 or DuckDB default 1-group files). V2 pages,
   trusted page indexes and uncompressed files are already split across workers, so inspect stays silent on them.

When neither applies, inspect reports `"Found nothing to improve in the statistics or the embeddings."`. It suggests a
`zpq repack` command only when `zpq repack` will accept the file (with `--codec snappy` for Zstd/Gzip embeddings), and
lists in one line any file metadata that will not carry over (`The copy loses: ...`). `--format json` includes
`data_pages` and `finding` alongside the full footer report.

`zpq repack FILE -o OUT` decodes every row and column in order (ignoring input statistics, page indexes and Bloom
filters) and writes a new v1 file targeting 32 MiB row groups, keeping the input's compression codec unless `--codec`
is given. Output statistics and page indexes are computed fresh from the data, and output bytes are identical for any
`-j`. A local output inherits the input's mode bits (masked by umask and never wider than an existing target). Safe
`ARROW:schema`, `pandas` and Spark notes pass through under the rule above. List element statistics, `sorting_columns`,
and per-column key-value metadata are not carried over; `BYTE_ARRAY` decimals are written as `INT32`, `INT64` or
`FIXED_LEN_BYTE_ARRAY` with the same precision, scale and field ID; signalling NaNs in scalar `FLOAT` and `FLOAT16`
columns become quiet NaNs. Columns zpq cannot rewrite without changing their type (`FINITE_VECTOR`, non-float
repeated columns, `INT96`, unsupported types/codecs/encodings, encrypted or external chunks) are refused (exit 2)
before any output file is created, and the input is never overwritten (including via symlinks, hardlinks, alternate
path spellings, or remote object aliases).

**Remote output.** A SELECT or flag query can write Parquet straight to S3 or Azure Blob Storage with
`-o`. Text and Arrow output require a local destination. Uploads overlap encoding and draw their part
buffers from the query budget. Keep the output and any trace separate from every input, including the
right side of a join.

```bash
zpq query data.parquet -o out.parquet \
  --filter "int8 BETWEEN -10 AND 10" \
  --select "name, qty * price AS revenue, coalesce(notes, '') AS notes"
```
