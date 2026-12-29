# Output format

This page is the contract for what `zpq query` prints on stdout, and for the JSON value of each type. The CLI, the
Lambda's `agg` response and libzpq share one writer for aggregate values, so those print the same way.

## Framing

The answer is the only thing on stdout. Diagnostics, and the summary that `--summary=json` asks for, go to stderr.

| `--format` | Shape | No rows |
|---|---|---|
| `ndjson` (default; `jsonl` is an alias) | one JSON object per row, each followed by `\n` | nothing (0 bytes) |
| `json` | one array of row objects on one line, then `\n`: `[{...},{...}]` | `[]` |
| `csv` | RFC 4180: a header row, then one record per row | the header row only |
| `parquet` | a Parquet file (needs `-o FILE`, `-o -`, or a stdout that is not a terminal) | a file with no rows |
| `arrow` | an uncompressed Arrow IPC stream | schema and end-of-stream marker |

Use `--format arrow -o result.arrows` to save a stream or pipe stdout to an IPC stream reader. `--format arrow` must
be passed explicitly (a named `-o` without `--format` writes Parquet regardless of extension).
It uses the same flat column types as the libzpq Arrow interface, including decimal128, temporal types,
nullable integers, UTF-8 and binary. Buffers are 64-byte aligned. A record batch ends with 65,536 rows, or with the
row that brings its values to 1 MiB, so the stream has the same bytes for every `-j` and `--max-memory`.
Arrow supports FLOAT, DOUBLE, and FLOAT16 LIST columns (including FINITE_VECTOR(n), exported as LIST), and refuses other
repeated leaves (including non-numeric LIST and MAP), decimal precision above 38, unsupported integer widths,
and logical annotations without a libzpq Arrow representation. The schema is checked before output begins.
If a query fails after starting an Arrow stream on stdout, its incomplete final message signals truncation to the reader.

Parquet for a pipe is usually written to an unnamed file under `TMPDIR` or `/tmp` first, and goes into the pipe once it
is complete. If `TMPDIR` isn't set and `/tmp` lives in memory, as on many Linux systems, that is `/var/tmp`. Without
room on a disk, one worker writes straight into the pipe.

A Parquet file keeps the field IDs of its input's columns when they all come from one table and none would be there
twice. After a join of tables with IDs, a GROUP BY or an aggregate, it has none, because a reader that goes by ID would
take one column for another. A column that is computed has none either.

The JSON output has no whitespace between tokens. Each row object has one key per output column, in column order:
- for `--columns`, schema order on Parquet input and the order given on CSV input;
- for `--select` and SQL, the order of the list;
- for an aggregate, the GROUP BY keys and then the aggregates, in the order given, or in SQL's SELECT order.

A key is the column's name or its alias. A STRUCT leaf is named by its dotted path (`"st.a"`). Repeated columns other
than FLOAT, DOUBLE, and FLOAT16 LISTs (and FINITE_VECTOR(n)) are refused in row output.

In a query, `x.y` without quotes is the first of these that exists:
- if a table is called `x`: its column `y`, field `y` of a struct `x`, field `y` of any struct in table `x`, a column
  whose own name is `x.y`;
- if none is: a column whose own name is `x.y`, field `y` of a struct `x`.

`x.y.z` is a column whose own name is that, or field `y.z` of a struct `x`, or field `z` of struct `y` or column `y.z` in
table `x`. If the table has both, it's ambiguous: write `x."y"."z"` for the field and `x."y.z"` for the column.
If several tables have a struct `x` with a field `y`, table `x` comes first. `"x"."y"` is never the column `x.y`. `"x.y"` is
that column, or the field with that path if there is no such column. An exact spelling comes before one that differs in
letter case, of a table as of a column. Flags and `UPDATE` know no table names, so there the second line applies. An
`UPDATE` is refused if a `SELECT` from its file would read another column by a name in its `WHERE`.

A query that fails part-way can leave a partial answer on stdout, and exits non-zero. Check the exit status
(`set -o pipefail` in a pipeline).

## Validation and skipped data

zpq validates every byte that can affect the answer; corruption confined to data proven irrelevant
(columns the query doesn't name, row groups that statistics rule out, rows behind a LIMIT) may go
undetected. This is a query contract, not a whole-file integrity check, and is subject to the statistics trust boundary
below.

Columns that a filter doesn't look at are read after it, and only as far as rows are left. A page whose rows the filter
rejects need not be decoded, so its corruption can go unreported. The same holds for rows that find no partner in a
join: the join's key is read first. A damaged page header, or a damaged page of a column that the query joins or groups
by, can stop the query all the same. To reach a later row in the same page, zpq reads the intervening levels and checks
that the stream has enough data. A well-formed dictionary code in a skipped row can go unchecked against the dictionary
size. The pages that are decoded follow the canonical error order below.

Separately, zpq prunes on footer/page statistics that pass corroboration: compatible type/order, counts,
bounds and consistency checks, plus the [known writer-version policy](writer-statistics.md). Corroboration does not compare those claims with all decoded values.
Internally consistent but false statistics can therefore produce a different answer from a full scan.
`--trust-stats` accepts additional plausible claims and statistics-as-answer; `--scan-all` ignores statistics.
It still reads only the columns that the query names, so it is not whole-file validation.

The fixture `ci/fixtures/parquet/false_bounds.parquet` pins this boundary. Its decoded rows have
`x = [100000,100001,100002]` and `v = [10,20,30]`, while the footer claims `x` is between 200000 and 200002.
`SELECT sum(v) AS s ... WHERE x=100001` currently returns NULL by default and 20 under `--scan-all`.
The fixture is generated by `write_false_bounds()` in `tools/zpq-gen stats_order`; the core test checks
both results deliberately.

`ci/fixtures/parquet/false_rows.parquet`, from `write_false_rows()` in the same place, does so for the row positions in a
page index. It has `v = 10 * x`, but the index of `v` puts each page after the first one row too early. If the index
comes along with the footer, `SELECT v ... WHERE x=10000` from an object store gives 100010 by default and 100000 under
`--scan-all`; a local file gives 100000 either way, since its reader uses the index of the filter's columns alone.

Canonical ordering after an observed decode failure is described in
[decode-errors.md](decode-errors.md).

## Row output

Without `--aggregate`, `--group-by` or a SQL aggregate, zpq prints one object per matching row:

```
$ zpq query tiny.parquet --filter 'value > 10'
{"id":2,"group":"a","value":20}
{"id":3,"group":"b","value":30}
```

## Aggregates without GROUP BY

A scalar aggregate prints exactly one row, even over no input rows. There, `count` is `0` and every other aggregate is
`null`:

```
$ zpq query tiny.parquet --aggregate 'count(*) AS n, sum(value) AS s, avg(value) AS a'
{"n":3,"s":60,"a":20}
$ zpq query tiny.parquet --filter 'value > 100' --aggregate 'count(*) AS n, sum(value) AS s, avg(value) AS a'
{"n":0,"s":null,"a":null}
```

`--format json` wraps that row in an array: `[{"n":3,"s":60,"a":20}]`.

## GROUP BY

GROUP BY prints one row per group: the keys first, then the aggregates. A NULL key is a group of its own, with a
`null` key. Groups come in the order they first appear in the input (files as given, then row groups, then rows), at
every `-j`. `ORDER BY` in SQL sets one. A GROUP BY that matches no rows prints
no rows: nothing in NDJSON, and `[]` in JSON.

```
$ zpq query tiny.parquet --group-by group --aggregate 'count(*) AS n, avg(value) AS mean'
{"group":"a","n":2,"mean":15}
{"group":"b","n":1,"mean":30}
```

## Join order

Without `ORDER BY`, a join's rows (and first-seen `GROUP BY` groups over a join) follow a deterministic stream order that
is identical at every `-j` and `--max-memory`: for `INNER` plans (no `LEFT`), the largest
table by footer rows overall (for a materialized CTE or derived table, its rows; ties broken by earlier `FROM` position) is
read in input order as the probe; when a `LEFT` join is present, the largest such table in table 0's `INNER`-only component
probes (a `LEFT` join's null-supplying side never probes), matching build rows for each probe row follow build input order,
repeated rows appear in their natural probe-order positions rather than grouped together, and an unmatched `LEFT` probe row
emits in its probe position with `NULL`s on the null-supplying side. Because table sizes decide which table probes, a `LEFT`
or `INNER` join's row order can differ from the order of its written left table; add `ORDER BY` when SQL output order matters.

Where the answer is the same in any order (one row of totals, or groups with an `ORDER BY` that has all their keys), zpq may read
another table and hold the largest one: if the footers show that the conditions leave at most a sixteenth as many of its rows as the
other table is certain to have. `--explain` says so. The side that is
read is also the one whose statistics are used to skip row groups by the held keys, so with a false footer the answer can go by which
one that is (see "Validation and skipped data").

Which table is joined next goes by the keys that can't fail. A key such as `CAST(a.s AS INT) = b.n` counts only if the join has no other.

## Values

A value prints the same way wherever it appears: in a row, as a GROUP BY key, or as a `min`/`max`. SQL NULL is `null`.

| Type | JSON | Example |
|---|---|---|
| INT8 to INT64 | integer | `-2`, `9223372036854775807` |
| UINT8 to UINT64 | integer, unsigned | `18446744073709551615` |
| integer `sum` | integer, exact. It can be past 64 bits, so parse JSON integers as arbitrary precision | `27670116110564327421` |
| DOUBLE, FLOAT, FLOAT16 | number, the shortest decimal that reads back as the same value, never with an exponent | `1.5`, `0.1`, `-0` |
| a float that is NaN or infinite | string | `"NaN"`, `"Infinity"`, `"-Infinity"` |
| DECIMAL(p, s) | number, exact, with all `s` fractional digits | `1.50`, `-0.05`, `300.00` |
| BOOLEAN | `true` / `false` | `true` |
| STRING, ENUM, JSON | string | `"a\"b"` |
| DATE | integer: days since 1970-01-01 | `19724` (2024-01-02) |
| TIME | integer, in the column's unit (ms, µs or ns) since midnight | `43200250` (12:00:00.250, ms) |
| TIMESTAMP | integer, in the column's unit (ms, µs or ns) since 1970-01-01 00:00 | `1704164645600000` (µs) |
| INT96 timestamp | integer: nanoseconds since 1970-01-01 00:00 | `1704070800000000000` |
| bytes, UUID, INTERVAL, BSON, GEOMETRY | see [binary-output.md](binary-output.md) | `{"base64":"/wA="}` |

Notes:
- **Floats.** A double that holds a whole number prints without a fraction (`1`, `15`), so a reader may take it as an
  integer: read numbers by value, not by their spelling. Large and tiny doubles print every digit: `1e300` prints as
  `1` followed by 300 zeros. The NaN and infinity strings are needed because JSON has no literal for them. In CSV they
  are the bare words `NaN`, `Infinity` and `-Infinity`.
- **Decimals.** A DECIMAL is written as exact text. A reader that parses JSON numbers as decimals (Python's
  `json.loads(s, parse_float=decimal.Decimal)`) gets the value exactly. One that parses them as doubles gets the
  nearest double.
- **Dates and times.** In JSON, DATE, TIME and TIMESTAMP print as their stored integers, and do not say their unit.
  Read the unit from `zpq schema`. CSV prints them as ISO text with the column's own fractional digits, and adds `Z`
  when the column is adjusted to UTC: `2024-01-02`, `12:00:00.250`, `2024-01-02 03:04:05.600000Z`.
  An infinite DATE or TIMESTAMP prints `infinity` or `-infinity` in CSV, as DuckDB prints it; in JSON it is its
  stored integer (±2147483647 days, or ±9223372036854775807 in the column's unit).
- **Strings.** JSON escapes `"`, `\`, `\n`, `\r`, `\t` and the other control characters (`\u0001`), and also
  U+2028 and U+2029. All other text passes through as UTF-8. A STRING value that is not valid UTF-8 is an error (exit
  1), not a replacement character.
- **CSV.** NULL is an empty unquoted field and the empty string is `""`. Bytes follow
  [binary-output.md](binary-output.md).

## Aggregate values

| Aggregate | JSON | Parquet (`-o`) |
|---|---|---|
| `count(*)`, `count(x)`, `count(DISTINCT x)` | integer, never null | INT64, required |
| `sum(x)`, integer or `BOOLEAN` `x` | integer, exact (see above); `null` over no values | INT64. A sum past 64 bits is refused (`AggIntTooWide`) |
| `sum(x)`, float `x` | number, or a NaN/infinity string | DOUBLE |
| `sum(x)`, DECIMAL(p, s) `x` | number with `s` fractional digits | DECIMAL(38, s) |
| `min(x)`, `max(x)` | as `x` prints | the type of `x` |
| `avg(x)`, integer, `BOOLEAN` or float `x` | number (DOUBLE); `null` over no values | DOUBLE |
| `avg(x)`, DECIMAL(p, s) `x` | number with `s + q - p` fractional digits, where `q = min(38, p + 4)` | DECIMAL(q, s + q - p) |
| `avg_state(x)` | `{"sum":..,"count":..}` | two columns, `<name>__sum` and `<name>__count` (also in Arrow and CSV) |

`avg(x)` is the mean as one plain number, in every format. For integer and `BOOLEAN` `x`, the values are summed exactly
and the sum is divided by the count once. For DECIMAL(p, s), the mean is exact and rounded half away from zero. It has up
to four more fractional digits than `x`, and never fewer integer digits: DECIMAL(9, 2) gives DECIMAL(13, 6), and p = 38
keeps the input type. That DECIMAL is the one value every consumer reads: an expression over it, a comparison, an
ORDER BY, a window, a CTE and a `-o` file see the same digits, so means that round alike are equal. To average as
DOUBLE, or at another scale, cast the argument: `avg(CAST(x AS DOUBLE))`, `avg(CAST(x AS DECIMAL(p, s)))`.

`avg_state(x)` is the same average, kept as state that you can merge. Its `sum` is a DOUBLE for integer, `BOOLEAN` and
float `x`. For DECIMAL `x` it is exact: in text output a number with the decimals of `x`, such as `39.96`, which can
have more than 38 digits, and in Parquet and Arrow a `DECIMAL(38, s)`. Its `count` is the number of non-null values.
Over no values it is `{"sum":null,"count":0}`. To get the overall mean across files or Lambda invocations, divide the
sum of the `sum`s by the sum of the `count`s. Averaging per-file means gives an incorrect answer. In CSV, Arrow and
Parquet, `avg_state` is the two columns `<name>__sum` and `<name>__count`.

```
$ zpq query tiny.parquet --group-by group --aggregate 'avg_state(value) AS st'
{"group":"a","st":{"sum":30,"count":2}}
{"group":"b","st":{"sum":30,"count":1}}
$ zpq query tiny.parquet --group-by group --aggregate 'avg_state(value) AS st' --format csv
group,st__sum,st__count
a,30,2
b,30,1
```

## The --summary=json line

`--summary=json` adds one JSON line on stderr once the answer is flushed and any named output file is published.
Without it nothing is printed there on success. A failure prints `{"type":"error","ok":false,"code":..,"message":..}`
instead, where `code` is the error's name and `message` the sentence the CLI would print.

```
$ zpq query tiny.parquet --filter 'value > 10' --aggregate 'count(*) AS n' --summary=json
{"type":"summary","ok":true,"rows":1,"output":null,"rows_in":3,"rows_scanned":3,"rows_matched":2,"bytes_in":1664,
"bytes_out":8,"files_in":1,"row_groups_in":2,"row_groups_pruned":0,"row_groups_full_match":1,"cols_stat_pruned":0,
"codec":null,"membership":{"bloom_pruned":0,"dict_pruned":0},"max_memory":30064771072,"total_ms":0,"total_us":461,
"output_us":14,"wall_ms":{"open":0,"parse":0,"scan":0,"footer":0},"worker_ms":{"decode":0,"filter":0,"fold":0,
"encode":0,"sink":0}}
```

(one line; wrapped here.)

### Rows

| Field | Counts |
|---|---|
| `rows` | rows in the answer, printed or written; after GROUP BY, HAVING, ORDER BY and LIMIT (1 for a scalar aggregate) |
| `rows_in` | every row of every input file |
| `rows_scanned` | rows in the row groups read: `rows_in` less what statistics or Bloom filters ruled out, and, under a LIMIT, never reached |
| `rows_matched` | rows of `rows_scanned` the filter kept (all, without one): what an aggregate folds, a write writes, and row output prints before ORDER BY and LIMIT. Each arm of a `UNION ALL` counts for itself. In a join, a table without a `WHERE` of its own adds nothing if a table it is joined with has one |

`rows_matched <= rows_scanned <= rows_in` always holds. A row output under a LIMIT stops reading once the limit is met,
so its `rows_scanned` and `rows_matched` count only what was read. The counts are the same at every `-j`, except for
a LIMIT top-N, whose workers may each read a row group before a cut passes over the rest.
`row_groups_pruned` counts row groups that statistics, a Bloom filter, a dictionary, or a join's keys ruled out; a group
the query never reached, because a LIMIT or a top-N cut stopped the read, is not counted as pruned. `membership` says
how many of them a Bloom filter or a dictionary ruled out. `cols_stat_pruned` is always 0, and only there for programs
that read it.

### Budget

| Field | Counts |
|---|---|
| `max_memory` | the effective memory budget the query ran with, in bytes: `--max-memory`, or the memory the host had available, less what a profile reserves from it. `--explain` prints the same number as its own `max_memory` |

A query whose memory runs out starts over with one worker and the smallest pieces rather than refusing a limit that one
worker's run fits. `--explain` lists both attempts, and the most workers that each phase may have.

### Byte copy

A write that copied input bytes as they are (a plain copy, or row groups that a filter keeps whole when all columns
are kept) adds `byte_copy`; other answers have no such field.

| Field | Counts |
|---|---|
| `bytes` | input bytes copied verbatim |
| `kernel_bytes` | of those, the bytes `copy_file_range` took, which it does only where the filesystem shares blocks: shared with the input, but for a run's unaligned head and tail, copied in the kernel |
| `written_bytes` | `bytes - kernel_bytes`: read and written, as on a filesystem that does not share blocks, a pipe or S3 |
| `pad_bytes` | zero bytes placed before copied runs to keep them at their input offset modulo 4 KiB |
| `path` | `range_copy` (every byte by the kernel), `write` (none) or `mixed` |

### CSV input

A query over one CSV file adds `csv`, with the types that the columns it uses turned out to have:
`"csv":{"types":{"id":"BIGINT","price":"DECIMAL(9,2)"}}`. [csv.md](csv.md) says how they are found.

### UPDATE

An UPDATE's summary has `"statement":"update"` and its own fields: `output` (the file written, null when no value
changed and nothing was), `rows_in`, `row_groups_pruned` (by the WHERE's statistics), `rows_matched`,
`values_changed` (matched rows whose value differed, over every SET column), `pages_rewritten`, `bytes_out`, then
`byte_copy` as above if a file was written, its `pad_bytes` the zero bytes in the headers of the rewritten pages, and
`total_ms` / `total_us`.

### Time

Every field is whole milliseconds (`_ms`, rounded down) or microseconds (`_us`).

- `total_ms` / `total_us`: wall-clock time of the query, from parsing the command to the summary.
- `output_us`: wall-clock time from the first output encoding or write through flushing and publication of the
  answer. Includes waits between output writes while scanning continues; never exceeds `total_us`. Worker encode
  and sink times remain in `worker_ms` and may exceed wall-clock time when summed across workers.
- `wall_ms`: wall-clock phases.
  - `open` opens the inputs, and reads and parses their footers.
  - `parse` parses the query and plans it.
  - `scan` runs it: reading, filtering, grouping, sorting and writing the rows.
  - `footer` writes the Bloom filters and the footer at the end of a Parquet file.

  The phases run one after another. Their sum is at most `total_ms`; the rest is mostly publishing a named file.
- `worker_ms`: each worker's time in each step of the scan, **summed over all workers**.
  - `decode` decompresses and decodes pages.
  - `filter` evaluates the filter.
  - `fold` folds rows into the aggregates (aggregates only).
  - `encode` encodes Parquet output (writes only).
  - `sink` writes the encoded bytes.

  One worker's steps do not overlap one another, but the workers run at once. With N workers, a step's sum can reach
  N times `wall_ms.scan`. A `worker_ms.decode` above `wall_ms.scan` is many workers decoding at once, not a slow decode.

libzpq's responses use the same row counters and the same `wall_ms` and `worker_ms` objects. Their other fields are in
the guide to Lambda requests in zpq's repository.
