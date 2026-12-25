# CSV input

zpq reads a CSV file as it reads Parquet: every SELECT runs over it, and one query can read both.

```sh
zpq query data.csv -o data.parquet
zpq query --query "SELECT a, b * 2 AS c FROM 'data.csv' WHERE a > 0" -o out.parquet
zpq query --query "SELECT k, count(*) AS n, sum(v) AS s FROM 'data-*.csv' GROUP BY k ORDER BY n DESC LIMIT 10"
zpq query --query "SELECT r.name, sum(s.v) AS v FROM 'sales.csv' s JOIN 'regions.parquet' r ON s.k = r.k GROUP BY r.name"
```

Two things differ from Parquet. A CSV file has to be local: one on S3 or Azure is refused. And it
says nothing about itself, so zpq looks at all of it before the query runs, also for a `LIMIT 1`. A file that is queried
often is better written to Parquet once.

## Which inputs are CSV

Under the default `--input-format auto`, a file whose first and last four bytes are `PAR1` is Parquet, whatever its name,
and any other local file named `.csv`, `.tsv` or `.txt` (any case) is CSV. `--input-format csv` reads any local file as
CSV (even if it starts and ends with `PAR1`), and `--input-format parquet` forces Parquet. Otherwise the file is read as
Parquet and refused when it is not.

Several files, by a glob or by name, are read in order as one table. They need the same columns in the same order and
compatible types for the values the query reads. Each file is typed separately. If `v` is BIGINT in one
and DECIMAL in another, `SELECT v` is refused, but `SELECT count(v)` can still count the non-NULL values.
`--csv-types` settles it, or a SELECT for each file with a CAST, combined with UNION ALL.

## Dialect

- RFC 4180: a field is quoted with `"`, and a quote inside a quoted field is doubled. A quote anywhere else, text after
  a closing quote, or a quote left open at the end of the file is refused. Backslash escapes are not read.
- Records end in LF or CRLF (mixed is fine); quoted fields may contain both. A last record without a newline is read.
  In multi-column CSVs, a blank line holds no record; in a one-column CSV, a blank line is read as `NULL`.
- UTF-8; a leading BOM is skipped. UTF-16 and UTF-32 are refused.
- The delimiter is the one of `,` tab `;` `|` that splits the first records into the most fields (`--csv-delimiter`
  overrides it). Every record must have as many fields as the first, or the file is refused.
- The first record is a header unless every field of it fits its column's type and some column is not text
  (`--csv-header`, `--csv-no-header`). Empty names become `columnN`; repeats get `_1`, `_2`.

## Values and types

An unquoted empty field is NULL; a quoted empty field is the empty string. `--csv-null STR` makes an unquoted `STR`
NULL too.

A column's type holds every one of its values exactly, or the column is `VARCHAR`. No value is rounded, truncated or
reinterpreted:

| type | its values |
|---|---|
| BIGINT | `-?(0\|[1-9][0-9]*)` in range: no `+`, no leading zeros (`02134` is text), no padding, no `-0` |
| DECIMAL(p,s) | canonical decimals up to 38 digits, and integers too wide for BIGINT; precision is the data's. A column holding a negative zero (`-0` or `-0.000`) can be DOUBLE instead, which keeps the sign |
| DOUBLE | exponent, `inf` or `nan` text whose double has the same digits: at most 15 significant digits, no overflow or underflow (`1e-400` is text) |
| DATE | `YYYY-MM-DD`, a valid date |
| TIMESTAMP | `YYYY-MM-DD[ T]HH:MM:SS[.f]`, microseconds; nanoseconds (TIMESTAMP_NS) when a fraction needs them and every value is within 1677-2262 |
| TIMESTAMP WITH TIME ZONE | the same with `Z` or `±HH:MM` on every value, stored as UTC instants |
| BOOLEAN | `true`, `false`, any case |
| VARCHAR | anything else in UTF-8 |
| BLOB | a column with bytes that are not UTF-8 |

The types come from all values of the file, not from a sample, so they are the same whatever a query reads and at every `-j`.
`--csv-strict` instead takes the types from the first 4 MiB of the file and refuses a later value that does not fit, at its line.
`--csv-types COL:TYPE,...` pins a column's type, refusing a value that does not fit it (timezone timestamps are spelled
`TIMESTAMPTZ` and `TIMESTAMPTZ_NS`). `--summary=json` reports the inferred types of columns the query uses under
`"csv":{"types":{...}}`.

## Filters, expressions and columns

Columns named with `--columns` or a plain `SELECT a, b` are written in the order given. The fields a query does not read
are still checked during type inference (a malformed record is refused even for a `count(*)`). The scan
then converts just the fields it needs.

A query is bound as it would be over the Parquet the file writes to, with the same functions, types and names, and its answer
is the one that Parquet gives, the same at every `-j`, including floating-point sums, averages, and variances (which are
exact until the final rounding and independent of row order). A DECIMAL keeps the file column's
type, past 18 digits as well.

`--explain` prints the plan as for any other query. The types are part of a plan, so the file is looked at for that too.

## Refusals

A malformed file gives exit 1. A failed write leaves a named destination unchanged. The message says where: the line (counted from 1, newlines inside quoted
fields included, as an editor counts them) and the byte offset (from 0) of the field or record at fault, and its
column where a field is: the malformed field, the value that does not fit its type, or, for a record with the
incorrect number of fields, the first field missing or the first past the header's (named `columnN` there, 0-based). An
empty or UTF-16 file is refused as a whole: the message names the file, and no line, byte or column.

## Memory

The file is mapped into memory. All workers look at it once together, for the types of its columns and for where its records
are. A record ends at a line break outside of quotes, and the number of quotes before a place says whether it is inside, so
the file can be cut into parts anywhere, also in the middle of a quoted field. After that the workers parse the parts side by
side, each only the fields that the query reads, and pass their rows on as the reader of Parquet does.

What a query holds is drawn from `--max-memory` as over Parquet: the rows being parsed, groups, sorted rows, the other side of
a join, and the output's row groups. The mapped file does not count towards it. A query that needs more starts again with one
worker and the smallest sizes, and is refused if that is not enough either.
