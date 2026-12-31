# What zpq believes, and how to turn it off

A Parquet file says things about itself: how many rows it has, and each column's smallest and greatest value and number of
NULLs. The spec says these must be accurate, but some writers get them wrong. A `parquet-mr 1.8.2` file in the test corpus
gives `2.00` as the `min` of a column that contains `1.00`.

- **By default** zpq believes a file's metadata about what it can skip: statistics that don't contradict themselves, the
  page index, Bloom filters and dictionaries. For the two statistics that failed most often across real writers — NULL
  counts and `FLOAT`/`DOUBLE`/`FLOAT16` ranges — zpq believes only writers on its [proven list](writer-statistics.md).
  Unlisted, unversioned and untested writers lose only those two shortcuts; ranges of integers, dates, texts and
  decimals stay believed unless a known-defect rule applies (known defective writers such as `@dsnp/parquetjs`,
  `parquet.js`, `parquets`, and `php-parquet` lose bounds on all columns, signed integers and dates included). It
  doesn't answer `min`, `max` or `count(column)` from statistics, but reads the values.
- **`--scan-all`** turns all of that off, and zpq tests every row.
- **`--trust-stats`** answers from statistics too, for files whose writer you know. It believes unlisted writers' NULL
  counts and float ranges, and statistics in files written by zpq before 0.7.2. Other known defects stay ignored. It
  also takes a missing count of NaN for zero, so `>`, `>=` and `ORDER BY ... DESC LIMIT` can leave out rows with NaN.

If your files come from a writer that isn't on the [proven list](writer-statistics.md), you have three options: pass
`--trust-stats` when you know that writer's statistics are accurate, rewrite a file once with `zpq repack IN -o OUT`
(which recomputes statistics from the values under `zpq`'s own name), or open an issue with a small file from that
writer containing `NULL`, `NaN`, infinities and `-0.0` so its source and output can be verified and listed.

zpq can't always notice that statistics, a page index or a Bloom filter are damaged or false. By default, and with
`--trust-stats`, they can then leave out rows that belong in the answer, or let in rows that don't. `--scan-all` uses
none of them: zpq reads the rows themselves and tests each one.

zpq does notice a bound that is longer or shorter than the column's values, such as 9 bytes for an INT64. It doesn't use
such a chunk's statistics or such a page index, not even with `--trust-stats`, and a copy leaves them out. Only binary
and text bounds may be cut short. One by one:

- **`count(*)`** is answered from the row group's `num_rows` (structural, not a statistic).
- **A join's row-group skips** use corroborated footer statistics, on by default, on the same trust boundary as the
  row-group pruning below. An inner or semi join on one comparable key skips the probe row groups wholly outside the
  keys the filtered dimension kept. Rows of the dimension that a further inner join is about to drop aren't among those:
  zpq tests the rows themselves for that, and believes no footer. But the fewer keys are left, the more row groups are
  skipped, so a false footer can cost rows that it wouldn't have cost beside other keys. Which keys are left doesn't
  depend on `-j` or `--max-memory`. The top-K cut (`ORDER BY col LIMIT n`, single-table or joined, on any sortable type)
  reads only the row groups whose bounds can still reach the n-th key. Internally consistent but false bounds can change
  the result, as for row-group pruning. `--scan-all` turns all of this off.
- **`IN` and `EXISTS`** on one integer, DATE, TIME or TIMESTAMP key keep a bit for each value between the footer's bounds, if those are
  close enough together. A key outside them ends the query with an error that says so; `--scan-all` runs it without them.
- **Row-group pruning** uses footer/page statistics that pass type/order and consistency checks. It goes both ways: a
  row group in which no row can match is skipped, and one in which every row must match is read without testing the
  filter again. Internally consistent but false bounds can therefore still skip matching rows, or let rows through that
  don't match; `--scan-all` ignores statistics and tests every row.
  See the [validation contract](output-format.md#validation-and-skipped-data).
- **`ORDER BY ... LIMIT n`** without a join reads first the row groups whose footer bounds promise the best rows, and
  none whose bounds can't reach the n-th row found so far. False bounds can leave out rows of the answer; `--scan-all`
  reads every row group.
- **Bloom filters** in a file rule out row groups for `=` and `IN`. A filter that lacks a value its row group holds
  hides those rows; `--scan-all` uses none.
- **Row positions** come from the page index's OffsetIndex, for local files too: where the bounds of a filter column's
  page rule it out, the rows that the OffsetIndex gives for that page are left out of every column. On the way to the
  next row it needs, zpq passes that column's pages, and if one doesn't begin where the OffsetIndex says, it reads the
  row group on from there without the index. It looks at every page it leaves out up to the last one that the bounds
  keep. An OffsetIndex that gives one page the place of another isn't noticed and can leave out other rows. In a local
  file, zpq doesn't always notice either that the index lacks a page. If the bounds rule out the page listed before it
  and every page listed after it, matching rows of the missing page are left out without an error. `--scan-all` uses no
  page index.
- **Pages in an object store** are left out by the page index, if that came along with the footer: a page isn't fetched
  if no row in it can match, whichever column it belongs to. Nor is it, even without a filter, if zpq fetches the other
  columns of `ORDER BY ... LIMIT n` last and none of the n rows is in it. So the row positions in a page index are
  believed, also for columns outside the filter. Each page that is fetched has to have the size and the number of rows that the index says,
  or its row group is fetched whole. An index that is false only about pages left out isn't noticed, and pairs the values
  of its column with other rows. This is on by default and off with `--scan-all`, or with `scan_all` in a request to
  Lambda or libzpq, where it also holds for the workers of a fan-out.
- **Dictionaries.** If every page of a column uses the dictionary, zpq skips the row group when no value in it can match.
  `SELECT DISTINCT`, `count(DISTINCT column)` and `GROUP BY` without aggregates also skip it if they have all of its
  values already. That every page uses the dictionary is what the footer's `encoding_stats` say, or its list of
  encodings if there are none. If that is false, matching rows or distinct values can be missing, and which ones can
  depend on `-j`. `--scan-all` reads the rows instead.
- **`UPDATE`** uses footer statistics, Bloom filters and dictionaries to find its rows, but never the page index. False
  statistics can make it miss a matching row or change one that doesn't match. With `--scan-all` it uses none of them.

Floats compare in total order, as they sort: NaN equals NaN and lies above every number, so `x > 5` and `NOT (x < 5)`
keep NaN rows. Float bounds leave NaN out, so a chunk whose max is below 5 can still hold rows passing `x > 5`. zpq
prunes such a chunk only when NaN is proven absent: by a `nan_count` of zero in the chunk's statistics or its page
index (a file declaring IEEE_754_TOTAL_ORDER must write one), or by the NaN probe, which runs lazily during the scan on
the chunk's values (its dictionary, when every page is coded). A missing count means NaN may be present. Such a chunk is never taken to match as a whole either, so every value in it is tested. zpq writes `nan_count` for every float chunk it encodes; a chunk it byte-copies keeps its source's
statistics, count or no count. In local files the probe reads uncompressed chunks only. For compressed ones the
filter's column is read first, and the row group's other columns only if one of its rows passes. From S3 and Azure zpq
fetches the filter's chunk first, whatever its codec, where that can spare at least 64 KiB of other columns. It fetches
those only if the probe finds a NaN or can't read the chunk. That takes at least one more request, and the chunk comes
twice.

If you know your writer's statistics are accurate, `--trust-stats` answers totals over a whole table from the footers,
without reading a data page:

```bash
zpq query data.parquet --aggregate "min(price), max(price)" --trust-stats
```

It answers `min` and `max` of signed integers, floats, decimals, dates, times and timestamps, `count(column)`, and `sum`
where the column has the same value in every row that has one. Each has to be a plain column: no `WHERE` or `GROUP BY`,
no `FILTER`, no `DISTINCT` and no expression inside. Every other total in the same query is worked out from the rows, and
so is one of these if the footers leave anything open:

- a bound is missing or marked as inexact, or contradicts the null count (a missing null count alone prevents `count(column)` and `sum`, while `min` and `max` can still answer from exact bounds);
- the greatest value or the sum of a float column where the count of NaN is missing or isn't zero. `min` leaves NaN out;
- a float whose answer would be zero, since bounds don't say whether it is `0.0` or `-0.0`;
- a float sum that could round, so that the order of adding would show;
- a column that the files store in different types or decimal scales, if a value might not fit the common one.

`--trust-stats` also reads a float chunk's missing `nan_count` as zero, and skips by its bounds as if it held no NaN.
PyArrow 25, for one, doesn't write that count. NaN lies above every number, so `x > 5`, `x >= 5` and `NOT (x < 5)` can
then leave out rows with NaN. So can `ORDER BY x DESC LIMIT n`, also after a join, a GROUP BY or a DISTINCT. `max`,
`sum`, and `WHERE isnan(x)` don't rely on a missing count: they read the column (unless `nan_count` is explicitly zero).

`--trust-stats` trades correctness on files with bad statistics for speed, per query. `--scan-all` takes no part of an
answer from statistics: row-group pruning is off and every filter is evaluated on decoded values (`count(*)` still comes
from the row counts). Only the order in which three or more tables are joined can still go by them, and with it the order
of the rows and which ones a `LIMIT` without `ORDER BY` returns.

`--fast-levels` is still accepted and changes nothing: whether a page has NULLs is always read from its levels, never from
statistics.

## Files written by zpq before 0.7.2

Copies, recompressions and merged files written by zpq before 0.7.2 could carry another writer's false statistics under
zpq's own `created_by` name — including signed integer and date bounds from writers such as `@dsnp/parquetjs`,
`parquet.js` and `php-parquet` — so by default zpq now ignores all bounds and NULL counts in files signed by zpq before
0.7.2 (in both footers and page indexes). `--trust-stats` uses them again for that query. Only pass it
if you know they're correct. `zpq repack IN -o OUT` decodes and re-encodes the values and writes fresh statistics under
`zpq version 0.7.2`.

zpq 0.6.0 to 0.6.4 can also write incorrect statistics of its own into a Parquet file. The values are right, but zpq and
other readers use the statistics to decide what to skip, so a filter on such a file can miss rows. It can happen when zpq does one of these:

- **It joins small row groups into larger ones,** as it does when it writes many small files into one, and the originals
  have one of these:
  - text beyond ASCII and other binary values, unsigned integers or fixed-length DECIMAL, with statistics that have only
    the old `min` and `max`, not `min_value` and `max_value`
  - FLOAT or DOUBLE with statistics in the page headers
  - INTERVAL or GEOMETRY
- **It changes a file with `UPDATE`,** and the file has one of these:
  - long strings, geospatial columns, or pages of floats that are all NULL or NaN
  - a FLOAT or DOUBLE column whose `0.0` or `-0.0` bound was replaced, or a `BYTE_ARRAY` DECIMAL whose bound had
    different leading bytes: the footer can still mark the old bound exact, so while zpq's own answers are right,
    other readers' `min` and `max` can be incorrect
  - a FLOAT or DOUBLE column with `NaN` values: `UPDATE` dropped `nan_count` while keeping the finite bounds; the bounds
    stay valid, but without that count readers that rely on them can miss `NaN` rows or return an incorrect `max` (in
    zpq that happens only with `--trust-stats`)

`zpq inspect` names the program that wrote a file, as in `created_by: zpq version 0.6.4`. A file changed by `UPDATE` still
names the program that wrote it first.

zpq 0.7.2 ignores these statistics by default when the file names zpq before 0.7.2. It can't recognize a file changed by
`UPDATE` that names another program, so read such a file with `--scan-all`. To repair either kind, repack it:

```sh
zpq repack damaged.parquet -o repaired.parquet
```

zpq reads every value and writes a new file with statistics computed from them. `damaged.parquet` stays as it was. If an
older zpq filtered a file by false statistics, the result can lack rows, and repacking it doesn't bring them back. Run
that query again on the original file.

`zpq repack` refuses files with INT96 timestamps, maps, `FINITE_VECTOR` columns or lists of anything but floats. For
those, leave the statistics out:

```sh
zpq query damaged.parquet --scan-all -o repaired.parquet
```

That file has no statistics, page index or Bloom filters for the columns that zpq copied, so readers can't skip anything
by them.

Any plain copy of a single file without recompression keeps the original writer's name and its carried claims (including
page-header statistics). Whenever zpq signs an output with its own name (`zpq version 0.7.2`) — recompressing with
`--codec`, merging multiple files, or copying a whole row group in a filtered query — it strips all carried claims
(statistics, page-header statistics, page indexes, `encoding_stats` and carried Bloom filters) from any copied chunk
whose source column is not proven, even with `--trust-stats`. Recompressed or merged copies of files from unknown
writers therefore have no ranges until rewritten with `zpq repack IN -o OUT`. With `--scan-all` every copy leaves all
carried claims out regardless of writer. Where zpq merges row groups, it counts the pages afresh.
