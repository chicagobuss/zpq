# CLI output contract

Summary of CLI output formats, destinations and exit status. The full output contract is [output-format.md](output-format.md).

Every query emits answer rows as NDJSON by default, including scans, projections, scalar aggregates and grouped
aggregates. Each line is a row object; scalar aggregates produce one row. `jsonl` remains an alias for `ndjson`.
`--format json` emits an array of row objects, `--format csv` RFC 4180 CSV, `--format arrow` an uncompressed Arrow IPC
stream, and `--format parquet` Parquet. These flags apply to SQL and flag queries alike.

CSV has a header row, then one row per answer row, for scans and aggregates alike. A NULL is an empty, unquoted field
and an empty string `""`; a field is quoted when it holds a comma, a quote or a line break. BOOLEAN prints `true` /
`false`, DECIMAL every digit of its scale, DATE `YYYY-MM-DD`, TIME `HH:MM:SS.fff` and TIMESTAMP (INT96 included)
`YYYY-MM-DD HH:MM:SS.fff`, with the column's own number of fractional digits and a trailing `Z` when it is adjusted to
UTC. Bytes follow the JSON rules ([docs/binary-output.md](binary-output.md)): text as text, a UUID as
8-4-4-4-12, and what JSON prints as an object (bytes that are not UTF-8, BSON and GEOMETRY, INTERVAL) as that object's
JSON text in a quoted field. An average is one column; an `avg_state` is two, `<name>__sum` and `<name>__count`, as a
Parquet or Arrow write holds it. `--limit` and SQL `LIMIT` / `OFFSET` count rows, never the header.

Nothing is written to stdout before the first rows are ready, not even a CSV header or the `[` of a JSON array: a query
that fails before then leaves stdout empty.

Without an `AS`, `--group-by` / `--aggregate` flags use the bare function name (for example `sum`) unless names collide.
In SQL, an unaliased aggregate is named by its call as written (for example `sum(x)`), or by its bare function name only
when there is no `GROUP BY`, no collision, and only arithmetic surrounds it. Other computed columns are in
[capabilities.md](capabilities.md). For aggregates and windows:

- An aggregate over a join's key is named for the column it was written with: in a join `ON a.k = d.id`, `count(d.id)`
  beside `count(*)` is `count(id)`, not `count(k)`.
- `sum(a.x), sum(d.x)` over two tables are `sum(a.x)` and `sum(d.x)`.
- The condition of a FILTER stands as written, `NOT (a AND b)` and `ILIKE` included.
- A constant is named as written with `GROUP BY ALL` too: `2 * 3`, not `(2 * 3)`.
- A window with an INTERVAL in its frame has it as written: `RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW`.

```sh
zpq query input.parquet --limit 10                          # NDJSON rows
zpq query input.parquet --aggregate 'count(*) AS n'          # {"n":...}
zpq query --query "SELECT k, count(*) AS n FROM 'input.parquet' GROUP BY k" --format json
zpq query input.parquet -o answer.parquet                    # file only; stdout empty
zpq query input.parquet -o answer.json --format json         # JSON file
zpq query input.parquet --format csv > rows.csv                # CSV, header row first
zpq query input.parquet -o - --format parquet > answer.parquet
zpq query input.parquet --summary=json > rows.ndjson 2> diagnostics.ndjson
```

A named `-o FILE` defaults to Parquet regardless of its extension and leaves stdout empty. Explicit `--format`
overrides that default. `-o -` selects stdout and defaults to NDJSON; explicit Parquet also streams to stdout without
`-o`. Binary stdout refuses a terminal. Where whole row groups are copied into a Parquet output
(`SELECT *`, `--columns`, or `--select` / SQL `SELECT` listing every column in file order without a filter or a limit),
every type stays as it is. Elsewhere INT96 is written as a
TIMESTAMP in nanoseconds and FLOAT16 as DOUBLE, a struct stays whole, and lists and maps are refused. Arrow IPC takes
the fields of a struct, but not the struct.

zpq can't copy the row groups of a file that has a DECIMAL stored as `BYTE_ARRAY` or in more than 16 bytes, or a column
of the NULL type that isn't stored as `INT32`, even if you don't ask for that column. From such a file it writes the
values again: INT96 becomes a TIMESTAMP in nanoseconds, FLOAT16 next to an INT96 becomes DOUBLE, and lists, maps, and a
DECIMAL with more than 38 digits or in more than 16 bytes are refused. Name the columns without them (`--columns a,b`),
or first write the file again with a tool that stores a DECIMAL as `INT32`, `INT64` or up to 16 bytes.

Parquet and Arrow IPC aggregate output reject integer sums outside int64 (`AggIntTooWide`); text output retains exact i128 sums.
An S3 or Azure `-o` destination takes Parquet output (copies, filtered writes, aggregates, and limited writes); text
formats and Arrow IPC are refused before execution with exit 2 (`zpq query: only Parquet can be written to a remote destination`).
`--explain` still prints one plan JSON object without executing or writing an answer, even when `-o` is supplied.

An UPDATE prints no rows. It writes the edited file in place, or to `-o FILE`, which can't be `-`, and nothing at all if no
value changes. `--format` and `--limit` are refused (exit 2).

`--limit N` caps final result rows for every format and destination, after grouping and ordering. SQL LIMIT has the
same semantics; combining it with `--limit` is an error. LIMIT 0 validates the query and schema without decoding data
pages. A subquery used as a value is the exception: it runs before the query, so it reads its pages and can fail with
an error of its own, such as a division by zero. Empty NDJSON is zero bytes, empty JSON is `[]` followed by a newline, and empty Parquet retains its schema.
A scalar aggregate over empty input still emits one row unless the final limit or offset excludes it. Column order,
input/group order, exact numeric digits and nulls are the same in every format: avg is one value, avg_state its
`{sum,count}` object in JSON and its split columns in CSV, Arrow and Parquet. Grouped results still materialize.

Successful queries are silent on stderr unless diagnostics were requested. `--summary=json` emits one typed
`{"type":"summary","ok":true,"rows":N,"output":...}` line after the answer is flushed and a named file is published.
It counts rows four ways: `rows` in the answer, `rows_in` in the inputs, `rows_scanned` in the row groups read, and
`rows_matched` kept by the filter. Its times are wall clock (`total_ms`, `output_us`, `wall_ms`) or, in `worker_ms`,
summed over the workers, so a `worker_ms.decode` above `total_ms` means several workers decoded at once.
[docs/output-format.md](output-format.md) defines every field. `total_us` includes formatting, flushing and
publication and excludes writing the summary. In this mode failures emit a typed `error` line and JSON profile
summaries a typed `profile` line; text profile summaries are rejected. libzpq's responses carry
the same row counters and time objects.

Exit status is 0 for success, 1 for read/decode/write failure, 2 for invalid or unsupported options/queries, and 141
when a consumer closes stdout. The 2 is for a query refused before it starts to run, whichever of its parts is
refused: a CTE, a derived table, a join, a window or a set operation. Errors that a running query can end with too exit
with 1 even where they show earlier: a value that overflows or can't be converted, also in a constant, too little
memory, and a `sum` past 64 bits under `-o` (`AggIntTooWide`). Missing, damaged or encrypted files and
incompatible input schemas also give exit 1.
Disk-full errors remain failures. Named local outputs use an exclusive sibling
temporary file and atomic rename: failures remove the temporary and preserve the old target. If zpq is killed, also by
Ctrl-C, the old target stays, but so does the temporary, `NAME.PID.0.zpq-tmp`: delete it. Input/output aliases,
including hard links, are rejected. This guarantees atomic visibility, not crash durability. S3 and Azure success follows
PUT or multipart completion; network errors can leave completion ambiguous and do not promise POSIX rename semantics.
Stdout and shell redirection cannot roll back: a failed NDJSON stream may end mid-record, JSON may lack its closing
bracket, and Parquet may lack its footer. Check exit status, including `set -o pipefail` in shell pipelines.

## Changes to diagnostics in 0.7.0

For joins, `rows_in`, `rows_scanned`, `bytes_in`, `files_in` and `row_groups_in` count all inputs. `bytes_in` also
includes the sizes of input files when printing rows. A row group the query never reaches because of a limit
doesn't count towards `row_groups_pruned`.

In `--summary=json`, read `membership.bloom_pruned` and `membership.dict_pruned` for the two pruning counts
and `csv.types` for inferred CSV types. Compared with 0.6.4, these fields have gone away:

- From `membership`, `filters`, `dictionaries`, `requests`, `bytes`, `suffix_bytes`, `bloom_stopped`,
  `dict_stopped`, `bloom_skipped_oversize`, `request_kb` and `us`.
- From `csv`, `read`, `chunks`, `restarts`, `narrowed` and `widened`.

`--profile-summary=json` has lost more, because zpq no longer times single column chunks or the steps of reading a local
file. These fields of 0.6.4 have gone away:

- `chunks`, `chunk_ns`, `top_chunks` and `peak_buffered_bytes`.
- From `phases`, `open`, `footer`, `prune`, `decompress` and `project`. Decompression is part of `decode` now.
- From `prune`, `pages`, `pages_skipped`, `skipped_by`, `stats_answered` and `filtered`. New is `dict_pruned`: how many of
  the `skipped` row groups a dictionary ruled out.
- From `io`, `mapped_files`, `mapped_bytes`, `why` and every field that begins with `local_` or `io_`. A query that reads
  only local files has no `io` at all.
- From `engine`, `read_ns`.

`meta` has `s3_preconnect_ns` and `s3_preconnect_opened` only if zpq opened connections ahead of the first request.
Before, they were always there, as `null` and `0` if it hadn't. The text form of `--profile-summary` has lost the same
details, among them the list of the slowest column chunks.

Keep the `--profile` file separate from every input, the output and any file receiving the answer on stdout.
The CLI refuses a collision with exit 2. A shell can truncate a file named after `>` before zpq starts.
