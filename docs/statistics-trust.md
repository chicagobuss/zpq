# What zpq believes, and how to turn it off

A Parquet file says things about itself: how many rows it has, and each column's smallest and greatest value and number of
NULLs. The spec says these must be accurate, but some writers get them wrong. A `parquet-mr 1.8.2` file in the test corpus
gives `2.00` as the `min` of a column that contains `1.00`.

- **By default** zpq believes a file's metadata about what it can skip: statistics that don't contradict themselves, the
  page index, Bloom filters and dictionaries. It doesn't answer `min`, `max` or `count(column)` from statistics, but reads
  the values.
- **`--scan-all`** turns all of that off, and zpq tests every row.
- **`--trust-stats`** answers from statistics too, for files whose writer you know. It also takes a missing count of NaN
  for zero, so `>` and `>=` can leave out rows with NaN.

If a file's metadata is false in a way that zpq can't notice, the first can give an incorrect answer and the second
can't. One by one:

- **`count(*)`** is answered from the row group's `num_rows` (structural, not a statistic).
- **A join's row-group skips** use corroborated footer statistics, on by default, on the same trust boundary as the
  row-group pruning below. An inner or semi join on one comparable key skips the probe row groups wholly outside the
  keys the filtered dimension kept. The top-K cut (`ORDER BY col LIMIT n`, single-table or joined, on any sortable type)
  reads only the row groups whose bounds can still reach the n-th key. Internally consistent but false bounds can change
  the result, as for row-group pruning. `--scan-all` turns both off.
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
  page rule it out, the rows that the OffsetIndex gives for that page are left out of every column. Incorrect positions
  leave out other rows; `--scan-all` uses no page index.
- **Pages in an object store** are left out by the page index, if that came along with the footer: a page isn't fetched
  if no row in it can match, whichever column it belongs to. So the row positions in a page index are believed, also for
  columns outside the filter. Each page that is fetched has to have the size and the number of rows that the index says,
  or its row group is fetched whole. An index that is false only about pages left out isn't noticed, and pairs the values
  of its column with other rows. This is on by default and off with `--scan-all`, or with `scan_all` in a request to
  Lambda or libzpq, where it also holds for the workers of a fan-out.
- **Dictionaries.** If every page of a column uses the dictionary, zpq skips the row group when no value in it can match.
  `--scan-all` tests the rows instead.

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

`--trust-stats` also reads a float chunk's missing `nan_count` as zero, so `>` and `>=` prune on its bounds as if it
held no NaN; a NaN row in such a chunk is then lost. An answer never relies on that: without a count, `max` and `sum`
read the column.

`--trust-stats` trades correctness on files with bad statistics for speed, per query. `--scan-all` uses no
statistics at all: row-group pruning is off and every filter is evaluated on decoded values (`count(*)` still comes
from the row counts).

`--fast-levels` is still accepted and changes nothing: whether a page has NULLs is always read from its levels, never from
statistics.
